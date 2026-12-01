#!/usr/bin/env python3
"""End-to-end self-test for the CPU whole-core scheduler.

Stdlib only (urllib), so it runs with the system Python or the project venv
against a server started natively (uvicorn) or via Docker Compose.

Usage:
    python3 scripts/selftest.py --base-url http://127.0.0.1:8000 \
        [--cancel-iterations 2] [--report /tmp/selftest_report.json]

Checks:
  0. /health and /docs + /openapi.json reachable.
  1. Concurrent jobs get disjoint, complete whole cores of one NUMA node and
     both report positive ops/s.
  2. Overcommit queueing: a job that cannot fit waits; after the holder
     releases cores (child reaped), the queued job starts and succeeds;
     core counts return to full.
  3. A request exceeding eligible whole-core capacity is rejected with a
     failure reason (dispatch refusal).
  4. Cancellation during startup (use JOB_STARTUP_GATE_DELAY_MS>0 on the
     server for a deterministic gate race) ends the job as cancelled, all
     cores are released, no benchmark worker remains, and a probe job can
     immediately use the freed core.
  5. SMT comparison: one eligible 2-thread whole core is held for both
     phases; the solo phase binds only the primary logical CPU, the parallel
     phase binds both siblings; per-CPU ops/s and the change percentage are
     published only after both phases succeed.
  6. SMT phase-switch cancel (requires SMT_SWITCH_DELAY_MS>0, enabled with
     --require-smt-switch): the cancel is accepted between the two phases,
     phase two never starts, no comparison is published, the child is reaped
     and the whole core is released before a probe job reuses it.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

TERMINAL = {"succeeded", "cancelled", "failed"}


class Client:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def request(self, method: str, path: str, body=None, timeout: float = 30.0):
        data = json.dumps(body).encode() if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            self.base + path, data=data, method=method, headers=headers
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                try:
                    return resp.status, json.loads(raw) if raw else None
                except json.JSONDecodeError:
                    return resp.status, raw
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                return exc.code, json.loads(raw)
            except json.JSONDecodeError:
                return exc.code, {"detail": raw}
        except Exception as exc:  # connection errors etc.
            return 0, {"_connection_error": repr(exc)}

    def wait_health(self, deadline_s: float = 40.0) -> dict:
        t0 = time.time()
        last = None
        while time.time() - t0 < deadline_s:
            status, body = self.request("GET", "/health", timeout=3)
            if status == 200 and isinstance(body, dict) and body.get("status") == "ok":
                return body
            last = (status, body)
            time.sleep(0.25)
        raise RuntimeError(f"health check failed after {deadline_s}s: {last}")

    def wait_terminal(self, job_id: str, timeout: float = 90.0,
                      interval: float = 0.1) -> dict:
        t0 = time.time()
        job = {}
        while time.time() - t0 < timeout:
            status, job = self.request("GET", f"/jobs/{job_id}")
            if status != 200:
                raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {job}")
            if job["state"] in TERMINAL:
                return job
            time.sleep(interval)
        return job  # last state; callers assert on terminal state

    def wait_settled(self, job_id: str, timeout: float = 30.0) -> dict:
        """Wait until terminal AND the runner's reap/release events are logged."""
        t0 = time.time()
        job = {}
        while time.time() - t0 < timeout:
            status, job = self.request("GET", f"/jobs/{job_id}")
            if status != 200:
                raise RuntimeError(f"GET /jobs/{job_id} -> {status}: {job}")
            events = event_order(job)
            if job["state"] in TERMINAL and "cores_released" in events:
                return job
            time.sleep(0.05)
        return job  # last state; assertions surface the missing settlement


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []
        self.started = time.time()

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        flag = "PASS" if ok else "FAIL"
        print(f"[{flag}] {name}" + (f" — {detail}" if detail else ""))
        return ok

    def summary(self) -> tuple[int, int]:
        passed = sum(1 for c in self.checks if c["ok"])
        return passed, len(self.checks) - passed


def topology_maps(topo: dict):
    core_map: dict[tuple, set[int]] = {}
    node_eligible: dict[int, int] = {}
    for node in topo["nodes"]:
        node_eligible[node["numa_node"]] = node["eligible_whole_cores"]
        for core in node["cores"]:
            key = (core["numa_node"], core["package_id"], core["core_id"])
            core_map[key] = set(core["logical_cpus"])
    return core_map, node_eligible


def event_ts(job: dict, event_name: str) -> float | None:
    for ev in job.get("events", []):
        if ev["event"] == event_name:
            return ev["ts"]
    return None


def event_order(job: dict) -> list[str]:
    return [ev["event"] for ev in job.get("events", [])]


def check_api_surface(client: Client, rep: Report) -> None:
    print("\n== 0. OpenAPI / 健康检查 / 404 ==")
    status, spec = client.request("GET", "/openapi.json", timeout=10)
    paths = set(spec.get("paths", {}).keys()) if isinstance(spec, dict) else set()
    required = {"/jobs", "/jobs/{job_id}", "/jobs/{job_id}/cancel",
                "/api/jobs", "/api/jobs/{job_id}", "/api/jobs/{job_id}/cancel",
                "/api/topology", "/health",
                "/smt-comparisons", "/smt-comparisons/{job_id}",
                "/api/smt-comparisons", "/api/smt-comparisons/{job_id}"}
    missing = required - paths
    rep.check("OpenAPI 包含提交/查询/取消/拓扑/SMT 对照路由（含 /api 别名）",
              status == 200 and not missing,
              f"status={status}, missing={sorted(missing)}")
    status, body = client.request("GET", "/health", timeout=5)
    rep.check("/health 正常", status == 200 and body.get("status") == "ok",
              json.dumps(body, ensure_ascii=False))
    status, _ = client.request("GET", "/jobs/does-not-exist-xyz", timeout=5)
    rep.check("未知作业返回 404", status == 404, f"status={status}")


def check_docs_html(client: Client, rep: Report) -> None:
    """Raw fetch because /docs is HTML; also verify vendored Swagger assets."""
    try:
        with urllib.request.urlopen(client.base + "/docs", timeout=10) as resp:
            html = resp.read().decode("utf-8", errors="replace")
            ok = resp.status == 200 and "swagger" in html.lower()
            local_asset = "/static/swagger/swagger-ui-bundle.js" in html
            cdn_asset = "cdn.jsdelivr.net" in html
            rep.check("GET /docs 返回 200 且为 Swagger 页面", ok, f"bytes={len(html)}")
            rep.check("/docs 引用本地 vendored Swagger 资源（离线可用）",
                      local_asset and not cdn_asset,
                      f"local_ref={local_asset} cdn_ref={cdn_asset}")
        with urllib.request.urlopen(
            client.base + "/static/swagger/swagger-ui-bundle.js", timeout=15
        ) as resp:
            blob = resp.read()
            rep.check("本地 swagger-ui-bundle.js 可下载且体积正常",
                      resp.status == 200 and len(blob) > 500_000,
                      f"status={resp.status} bytes={len(blob)} ctype={resp.headers.get('content-type')}")
        with urllib.request.urlopen(
            client.base + "/static/swagger/swagger-ui.css", timeout=15
        ) as resp:
            blob = resp.read()
            rep.check("本地 swagger-ui.css 可下载",
                      resp.status == 200 and len(blob) > 50_000,
                      f"status={resp.status} bytes={len(blob)}")
    except Exception as exc:
        rep.check("GET /docs / 静态资源", False, repr(exc))


def validate_job_allocation(job: dict, core_map: dict, affinity: set[int],
                            online: set[int], rep: Report, label: str) -> None:
    rep.check(f"{label}: 作业终态 succeeded", job["state"] == "succeeded",
              f"state={job['state']} reason={job.get('failure_reason')}")
    rep.check(f"{label}: ops_per_second 为正数",
              isinstance(job.get("ops_per_second"), (int, float)) and job["ops_per_second"] > 0,
              f"ops/s={job.get('ops_per_second')}, total={job.get('total_operations')}, "
              f"elapsed={job.get('elapsed_seconds')}")
    allocated = job.get("allocated_cores") or []
    bound = job.get("bound_cpus") or []
    rep.check(f"{label}: 分配核数 == 请求 {job['physical_cores']}",
              len(allocated) == job["physical_cores"],
              f"allocated={len(allocated)} requested={job['physical_cores']}")
    expected_cpus: set[int] = set()
    same_node = {c["numa_node"] for c in allocated}
    for core in allocated:
        key = (core["numa_node"], core["package_id"], core["core_id"])
        siblings = core_map.get(key)
        rep.check(
            f"{label}: 核 {key} 上报逻辑CPU与拓扑兄弟线程一致",
            siblings is not None and set(core["logical_cpus"]) == siblings,
            f"reported={core['logical_cpus']} topo={sorted(siblings) if siblings else None}",
        )
        expected_cpus.update(core["logical_cpus"])
    rep.check(f"{label}: 只使用同一个 NUMA 节点", len(same_node) == 1,
              f"nodes={sorted(same_node)}")
    rep.check(f"{label}: bound_cpus 等于所分配整核的全部兄弟线程",
              sorted(bound) == sorted(expected_cpus),
              f"bound={bound} expected={sorted(expected_cpus)}")
    rep.check(f"{label}: 绑定 CPU 全部在线且在服务亲和掩码内",
              set(bound) <= online and set(bound) <= affinity,
              f"bound={bound}")


def test_concurrent(client: Client, topo: dict, core_map, affinity, online,
                     E: int, rep: Report) -> dict:
    print("\n== 1. 并发分核（两个作业同时跑，各领整核） ==")
    k = max(1, E // 2)  # 两个作业恰好/最多瓜分同一 NUMA 节点的可分配整核
    print(f"topology: eligible whole cores per node={ {n['numa_node']: n['eligible_whole_cores'] for n in topo['nodes']} }; "
          f"concurrent jobs request {k} core(s) each")
    bodies = [
        {"duration_seconds": 2.0, "physical_cores": k, "name": "conc-A"},
        {"duration_seconds": 2.0, "physical_cores": k, "name": "conc-B"},
    ]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(client.request, "POST", "/jobs", b) for b in bodies]
        posted = [f.result(timeout=30) for f in futs]
    for status, body in posted:
        rep.check("并发提交返回 201", status == 201 and isinstance(body, dict) and "id" in body,
                  f"status={status} body={body if status != 201 else body.get('id')}")
    ids = [b["id"] for _s, b in posted]
    jobs = [client.wait_terminal(jid, timeout=120) for jid in ids]
    for label, job in zip(("A", "B"), jobs):
        validate_job_allocation(job, core_map, affinity, online, rep, f"并发作业{label}({job['id']})")
    a, b = jobs
    cpu_a, cpu_b = set(a.get("bound_cpus") or []), set(b.get("bound_cpus") or [])
    keys_a = {(c["numa_node"], c["package_id"], c["core_id"]) for c in a.get("allocated_cores", [])}
    keys_b = {(c["numa_node"], c["package_id"], c["core_id"]) for c in b.get("allocated_cores", [])}
    rep.check("并发两作业绑定的逻辑 CPU 集合互不相交", cpu_a.isdisjoint(cpu_b),
              f"A={sorted(cpu_a)} B={sorted(cpu_b)}")
    rep.check("并发两作业占用的物理整核互不相交", keys_a.isdisjoint(keys_b),
              f"A_cores={sorted(keys_a)} B_cores={sorted(keys_b)}")
    rep.check("两作业合计占用不超过可分配整核数",
              len(keys_a | keys_b) <= E, f"used={len(keys_a | keys_b)} E={E}")
    print(f"  >> A ops/s={a.get('ops_per_second')} total={a.get('total_operations')} "
          f"cpus={a.get('bound_cpus')}")
    print(f"  >> B ops/s={b.get('ops_per_second')} total={b.get('total_operations')} "
          f"cpus={b.get('bound_cpus')}")
    return {"ids": ids, "jobs": jobs, "k": k}


def test_queue(client: Client, E: int, rep: Report) -> None:
    print("\n== 2. 超售排队与释放后启动 ==")
    # Q1 takes EVERY eligible whole core of the best node for 1.5s.
    st, q1 = client.request("POST", "/jobs",
                             {"duration_seconds": 1.5, "physical_cores": E, "name": "queue-holder"})
    rep.check("提交占满整节点的 Q1 返回 201", st == 201, f"status={st}")
    q1_id = q1["id"]
    # Wait until Q1 actually holds the lease (state starting/running).
    t0 = time.time()
    while time.time() - t0 < 10:
        _s, j = client.request("GET", f"/jobs/{q1_id}")
        if j["state"] in ("starting", "running"):
            break
        time.sleep(0.02)
    else:
        rep.check("Q1 进入 starting/running", False, f"last={j['state']}")
    rep.check("Q1 已分配全部 E 个整核", len(j.get("allocated_cores") or []) == E,
              f"allocated={len(j.get('allocated_cores') or [])} E={E}")

    # Q2 needs just one core; no free whole core remains -> must queue.
    st, q2 = client.request("POST", "/jobs",
                            {"duration_seconds": 1.0, "physical_cores": 1, "name": "queue-waiter"})
    rep.check("提交 Q2 返回 201", st == 201, f"status={st}")
    q2_id = q2["id"]

    saw_queued = threading.Event()
    stop_sample = threading.Event()

    def sample_q2():
        while not stop_sample.is_set():
            _s, jj = client.request("GET", f"/jobs/{q2_id}", timeout=5)
            if jj.get("state") == "queued":
                saw_queued.set()
            if jj.get("state") in TERMINAL:
                return
            time.sleep(0.02)

    sampler = threading.Thread(target=sample_q2, daemon=True)
    sampler.start()

    q1_done = client.wait_terminal(q1_id, timeout=60)
    rep.check("Q1 正常 succeeded", q1_done["state"] == "succeeded",
              f"state={q1_done['state']} reason={q1_done.get('failure_reason')}")
    release_ts = event_ts(q1_done, "cores_released")
    reap_ts = event_ts(q1_done, "child_reaped")
    rep.check("Q1 先回收子进程再释放核（事件顺序 child_reaped < cores_released）",
              reap_ts is not None and release_ts is not None and reap_ts <= release_ts + 1e-6,
              f"reaped={reap_ts} released={release_ts}")

    q2_done = client.wait_terminal(q2_id, timeout=60)
    stop_sample.set()
    sampler.join(timeout=3)
    rep.check("Q2 曾处于 queued 等待", saw_queued.is_set(), "采样到 queued 状态")
    rep.check("Q2 在 Q1 释放核后启动并 succeeded", q2_done["state"] == "succeeded",
              f"state={q2_done['state']} reason={q2_done.get('failure_reason')}")
    alloc_ts = event_ts(q2_done, "cores_allocated")
    rep.check("Q2 分配时刻不早于 Q1 释放时刻（核未提前腾退）",
              alloc_ts is not None and release_ts is not None and alloc_ts + 1e-6 >= release_ts,
              f"Q2_allocated={alloc_ts} Q1_released={release_ts}")
    rep.check("Q2 绑定 1 个整核且 ops>0",
              len(q2_done.get("allocated_cores") or []) == 1 and q2_done.get("ops_per_second", 0) > 0,
              f"cores={len(q2_done.get('allocated_cores') or [])} ops/s={q2_done.get('ops_per_second')}")
    print(f"  >> Q1 cpus={q1_done.get('bound_cpus')} ops/s={q1_done.get('ops_per_second')}")
    print(f"  >> Q2 cpus={q2_done.get('bound_cpus')} ops/s={q2_done.get('ops_per_second')}")

    st, topo_after = client.request("GET", "/api/topology")
    free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
    rep.check("全部作业结束后空闲整核恢复为 E", free_total == E, f"free={free_total} E={E}")


def test_rejection(client: Client, E: int, rep: Report) -> None:
    print("\n== 3. 凑不齐整核 -> 拒绝派工并给出原因 ==")
    too_many = E + 1
    st, job = client.request("POST", "/jobs",
                             {"duration_seconds": 1.0, "physical_cores": too_many,
                              "name": "impossible"})
    rep.check(f"提交 {too_many} 核请求返回 201（作业级失败而非 422）", st == 201, f"status={st}")
    done = client.wait_terminal(job["id"], timeout=30)
    rep.check("超额作业终态为 failed", done["state"] == "failed", f"state={done['state']}")
    reason = done.get("failure_reason") or ""
    rep.check("失败原因说明无法在同一 NUMA 节点凑齐整核/掩码限制",
              bool(reason) and ("整核" in reason or "亲和" in reason or "NUMA" in reason),
              reason[:300])
    rep.check("被拒作业未绑定任何 CPU", not done.get("bound_cpus"), f"bound={done.get('bound_cpus')}")
    print(f"  >> failure_reason: {reason[:260]}")


def test_smt_comparison(client: Client, topo: dict, core_map, affinity,
                        online, rep: Report) -> dict | None:
    print("\n== 5. SMT 对照作业（单跑 vs 同核双线程并行） ==")
    smt2_total = topo.get("smt2_eligible_whole_core_total")
    rep.check("拓扑输出包含双线程（SMT2）整核统计",
              isinstance(smt2_total, int),
              f"smt2_eligible_whole_core_total={smt2_total}")
    smt2_cores: list[dict] = []
    for node in topo["nodes"]:
        rep.check(
            f"NUMA{node['numa_node']} 节点含 SMT2 整核/空闲计数字段",
            "smt2_eligible_whole_cores" in node and "smt2_free_whole_cores" in node,
            str({k: v for k, v in node.items() if k.startswith("smt2")}),
        )
        for core in node["cores"]:
            if len(core["logical_cpus"]) == 2:
                smt2_cores.append(core)
    if not smt2_cores:
        rep.check("存在至少 1 个双线程可分配整核（否则跳过 SMT 对照实测）",
                  False, f"smt2_total={smt2_total}")
        return None
    rep.check("SMT2 整核统计与拓扑枚举一致", smt2_total == len(smt2_cores),
              f"reported={smt2_total} enumerated={len(smt2_cores)}")

    st, job = client.request("POST", "/smt-comparisons",
                             {"duration_seconds": 1.5, "name": "e2e-smt"})
    rep.check("提交 SMT 对照作业返回 201", st == 201 and job.get("kind") == "smt_comparison",
              f"status={st} body={str(job)[:240]}")
    jid = job["id"]
    done = client.wait_terminal(jid, timeout=120)
    events = event_order(done)
    rep.check("SMT 对照作业终态 succeeded", done["state"] == "succeeded",
              f"state={done['state']} reason={done.get('failure_reason')} events={events}")
    rep.check("成功后才发布对照成绩（smt_comparison 非空且 published=true）",
              bool(done.get("smt_comparison"))
              and done["smt_comparison"].get("published") is True,
              f"smt={str(done.get('smt_comparison'))[:300]}")
    rep.check("SMT 作业聚合级 ops_per_second 保持为空（成绩在 smt_comparison 内）",
              done.get("ops_per_second") is None,
              f"ops_per_second={done.get('ops_per_second')}")

    comp = done.get("smt_comparison") or {}
    core = comp.get("core") or {}
    primary = comp.get("primary_logical_cpu")
    sibling = comp.get("sibling_logical_cpu")
    key = (core.get("numa_node"), core.get("package_id"), core.get("core_id"))
    siblings = core_map.get(key)
    rep.check("对照独占一颗整核且两条逻辑 CPU 与拓扑兄弟线程一致",
              siblings is not None and {primary, sibling} == siblings
              and len(siblings) == 2,
              f"core={core} topo={sorted(siblings) if siblings else None}")
    rep.check("被比较/兄弟逻辑 CPU 均在线且在服务亲和掩码内",
              {primary, sibling} <= online and {primary, sibling} <= affinity,
              f"primary={primary} sibling={sibling}")

    solo, parallel = comp.get("solo") or {}, comp.get("parallel") or {}
    rep.check("单跑段只绑定 primary 一条逻辑 CPU",
              solo.get("bound_cpus") == [primary],
              f"solo_bound={solo.get('bound_cpus')} primary={primary}")
    rep.check("并行段绑定同核两条逻辑 CPU",
              sorted(parallel.get("bound_cpus") or []) == sorted([primary, sibling]),
              f"parallel_bound={parallel.get('bound_cpus')}")
    solo_stats = {s["logical_cpu"]: s for s in solo.get("cpu_stats", [])}
    par_stats = {s["logical_cpu"]: s for s in parallel.get("cpu_stats", [])}
    rep.check("单跑段仅含 primary 的逐 CPU 成绩",
              set(solo_stats) == {primary}, f"stats_cpus={list(solo_stats)}")
    rep.check("并行段含两条逻辑 CPU 的逐 CPU 成绩",
              set(par_stats) == {primary, sibling}, f"stats_cpus={list(par_stats)}")
    for label, stats, cpus in (
        ("单跑段", solo_stats, {primary}),
        ("并行段", par_stats, {primary, sibling}),
    ):
        for cpu in cpus:
            stat = stats.get(cpu) or {}
            rep.check(f"{label} cpu{cpu} ops/s 与运算次数均为正",
                      stat.get("ops_per_second", 0) > 0 and stat.get("operations", 0) > 0,
                      str(stat))
    rep.check("两段各自填写时长一致（duration_seconds=1.5）",
              solo.get("duration_seconds") == 1.5
              and parallel.get("duration_seconds") == 1.5,
              f"solo={solo.get('duration_seconds')} parallel={parallel.get('duration_seconds')}")

    solo_ops = comp.get("solo_ops_per_second")
    par_ops = comp.get("parallel_ops_per_second")
    change = comp.get("change_percent")
    expected_change = round((par_ops - solo_ops) / solo_ops * 100.0, 2)
    rep.check("顶层 solo/parallel ops/s 与逐 CPU 成绩一致",
              abs(solo_stats[primary]["ops_per_second"] - solo_ops) < 1e-6
              and abs(par_stats[primary]["ops_per_second"] - par_ops) < 1e-6,
              f"top=({solo_ops},{par_ops}) per_cpu=("
              f"{solo_stats[primary]['ops_per_second']},{par_stats[primary]['ops_per_second']})")
    rep.check("变化百分比 = (并行-单跑)/单跑×100（保留两位）",
              change == expected_change,
              f"change={change} expected={expected_change}")

    # Whole-core exclusivity: the job's lease covers both sibling threads and
    # the core is only released after the last child process is reaped.
    rep.check("作业 bound_cpus 覆盖整核两条兄弟线程",
              sorted(done.get("bound_cpus") or []) == sorted([primary, sibling]),
              f"bound={done.get('bound_cpus')}")
    ts_reap = max((e["ts"] for e in done["events"] if e["event"] == "child_reaped"),
                  default=None)
    ts_release = event_ts(done, "cores_released")
    rep.check("最后一段子进程回收后才释放整核（child_reaped <= cores_released）",
              ts_reap is not None and ts_release is not None
              and ts_reap <= ts_release + 1e-6,
              f"reaped={ts_reap} released={ts_release}")
    for required in ("smt_core_assigned", "smt_solo_phase_start",
                     "smt_solo_phase_finished", "smt_phase_switch",
                     "smt_parallel_phase_start", "smt_parallel_phase_finished",
                     "smt_comparison_published"):
        rep.check(f"事件链包含 {required}", required in events, f"events={events}")
    rep.check("两段各开一次闸门（start_gate_opened 出现两次）",
              events.count("start_gate_opened") == 2,
              f"count={events.count('start_gate_opened')}")

    st, topo_after = client.request("GET", "/api/topology")
    free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
    E = max(n["eligible_whole_cores"] for n in topo_after["nodes"])
    rep.check("SMT 对照结束后空闲整核恢复", free_total == E,
              f"free={free_total} E={E}")
    print(f"  >> primary=cpu{primary} solo={solo_ops} ops/s "
          f"parallel={par_ops} ops/s change={change}% "
          f"(sibling cpu{sibling} parallel={par_stats[sibling]['ops_per_second']} ops/s)")
    return {"id": jid, "comparison": comp}


def test_smt_switch_cancel(client: Client, rep: Report, E: int) -> None:
    print("\n== 6. SMT 换段取消（第二段不启动、不发布成绩、整核回收释放） ==")
    # Keep each phase short: the deterministic cancel window is the
    # SMT_SWITCH_DELAY_MS pause at the phase switch (configured server-side).
    st, job = client.request("POST", "/smt-comparisons",
                             {"duration_seconds": 1.0, "name": "smt-switch-cancel"})
    rep.check("提交长时长 SMT 对照作业返回 201", st == 201, f"status={st}")
    jid = job["id"]

    # Wait until the solo phase has finished and the job is sitting at the
    # phase switch, then accept the cancel there.  The server is expected to
    # run with SMT_SWITCH_DELAY_MS>0 for a deterministic window.
    saw_switch = False
    t0 = time.time()
    switch_deadline = t0 + 20
    while time.time() < switch_deadline:
        _s, cur = client.request("GET", f"/jobs/{jid}")
        names = event_order(cur)
        if "smt_phase_switch" in names and "smt_parallel_phase_start" not in names:
            saw_switch = True
            cs, cancel_resp = client.request("POST", f"/jobs/{jid}/cancel")
            rep.check("换段窗口内取消被受理（200, cancel_accepted=true）",
                      cs == 200 and isinstance(cancel_resp, dict)
                      and cancel_resp.get("cancel_accepted") is True,
                      f"status={cs} resp={str(cancel_resp)[:200]}")
            break
        if cur.get("state") in TERMINAL:
            break
        time.sleep(0.01)
    rep.check("采样到换段检查点（smt_phase_switch 之后、并行段之前）",
              saw_switch, f"last_events={event_order(cur)}")

    done = client.wait_settled(jid, timeout=40)
    events = event_order(done)
    rep.check("换段取消作业终态 cancelled", done["state"] == "cancelled",
              f"state={done['state']} events={events}")
    rep.check("单跑段已完成但并行段从未启动",
              "smt_solo_phase_finished" in events
              and "smt_parallel_phase_start" not in events
              and events.count("start_gate_opened") == 1,
              f"events={events}")
    rep.check("事件链含 smt_cancel_at_switch",
              "smt_cancel_at_switch" in events, f"events={events}")
    rep.check("取消后不发布对照成绩（smt_comparison 为空）",
              not done.get("smt_comparison"),
              f"smt={done.get('smt_comparison')}")
    rep.check("取消后无聚合 ops/s 成绩", done.get("ops_per_second") is None,
              f"ops={done.get('ops_per_second')}")
    ts_reap = event_ts(done, "child_reaped")
    ts_release = event_ts(done, "cores_released")
    rep.check("先回收子进程再释放整核",
              ts_reap is not None and ts_release is not None
              and ts_reap <= ts_release + 1e-6,
              f"reaped={ts_reap} released={ts_release}")

    st, topo_after = client.request("GET", "/api/topology")
    free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
    rep.check(f"换段取消回收后空闲整核恢复为 E={E}", free_total == E,
              f"free={free_total}")

    # Probe: the freed whole core must be usable by a normal job immediately.
    st, probe = client.request("POST", "/jobs",
                               {"duration_seconds": 1.0, "physical_cores": 1,
                                "name": "probe-after-smt-cancel"})
    rep.check("换段取消后探针作业提交 201", st == 201, f"status={st}")
    pdone = client.wait_terminal(probe["id"], timeout=45)
    rep.check("探针作业 succeeded 且 ops>0（腾出的整核可用）",
              pdone["state"] == "succeeded" and (pdone.get("ops_per_second") or 0) > 0,
              f"state={pdone['state']} ops/s={pdone.get('ops_per_second')} "
              f"cpus={pdone.get('bound_cpus')}")

    leftovers = find_bench_workers()
    rep.check("系统中无残留 app.bench_worker 子进程", not leftovers,
              f"leftovers={leftovers[:5]}")


def find_bench_workers() -> list[str]:
    try:
        out = subprocess.run(["pgrep", "-af", "app.bench_worker"],
                             capture_output=True, text=True, timeout=5)
        if out.returncode == 0:
            return [line for line in out.stdout.splitlines() if "selftest" not in line]
        return []
    except FileNotFoundError:
        return []  # pgrep unavailable; skip process-level check
    except Exception as exc:
        return [f"<pgrep error: {exc!r}>"]


def test_cancel_race(client: Client, E: int, iterations: int, rep: Report) -> None:
    print(f"\n== 4. 启动中取消竞态（{iterations} 轮）+ 腾核复用 ==")
    race_wins = 0
    for i in range(iterations):
        label = f"cancel#{i+1}"
        st, job = client.request("POST", "/jobs",
                                 {"duration_seconds": 30.0, "physical_cores": 1,
                                  "name": f"cancel-race-{i}"})
        rep.check(f"{label}: 提交返回 201", st == 201, f"status={st}")
        jid = job["id"]

        # Watch for the explicit startup window and issue the PRIMARY cancel
        # there, so the cancel response itself must be cancel_accepted=true
        # (the job is still active).  With JOB_STARTUP_GATE_DELAY_MS>0 the
        # post-bind/pre-gate window is wide and deterministic.
        pre_state = None
        t0 = time.time()
        cancel_resp = None
        while time.time() - t0 < 8:
            _s, cur = client.request("GET", f"/jobs/{jid}")
            pre_state = cur.get("state")
            if cur.get("state") in ("starting", "running"):
                cs, cancel_resp = client.request("POST", f"/jobs/{jid}/cancel")
                rep.check(f"{label}: 取消接口受理 (HTTP 200, cancel_accepted=true)",
                          cs == 200 and isinstance(cancel_resp, dict)
                          and cancel_resp.get("cancel_accepted") is True,
                          f"status={cs} resp={str(cancel_resp)[:220]}")
                break
            if cur.get("state") in TERMINAL:
                break
            time.sleep(0.005)

        # Idempotent repeat cancels must always answer 200.
        for _ in range(3):
            cs2, _ = client.request("POST", f"/jobs/{jid}/cancel", timeout=5)
            if cs2 != 200:
                rep.check(f"{label}: 重复取消返回 200", False, f"status={cs2}")
                break
        else:
            rep.check(f"{label}: 重复取消幂等返回 200", True)

        done = client.wait_settled(jid, timeout=25)
        events = event_order(done)
        won_gate = "cancel_before_gate" in events
        if won_gate:
            race_wins += 1
        rep.check(f"{label}: 作业终态 cancelled", done["state"] == "cancelled",
                  f"state={done['state']} events={events}")
        rep.check(f"{label}: 取消后未派发跑分（无 benchmark_finished/开闸）",
                  "benchmark_finished" not in events
                  and done.get("ops_per_second") is None,
                  f"events={events}")
        rep.check(f"{label}: 事件链包含 cancel_requested、child_reaped、cores_released",
                  all(name in events for name in
                      ("cancel_requested", "child_reaped", "cores_released")),
                  f"events={events}")
        ts_reap = event_ts(done, "child_reaped")
        ts_release = event_ts(done, "cores_released")
        rep.check(f"{label}: 先回收子进程再释放核",
                  ts_reap is not None and ts_release is not None
                  and ts_reap <= ts_release + 1e-6,
                  f"reaped={ts_reap} released={ts_release}")
        print(f"  >> {label} pre_cancel_state={pre_state} gate_race_won={won_gate} "
              f"events={events}")
        print(f"     reason: {done.get('failure_reason')}")

        # Cores must be fully released after reap.
        _s, topo_after = client.request("GET", "/api/topology")
        free_total = sum(n["free_whole_cores"] for n in topo_after["nodes"])
        rep.check(f"{label}: 取消回收后空闲整核恢复为 E={E}", free_total == E,
                  f"free={free_total}")

        # Probe: a fresh 1-core job must start and finish on the freed core.
        st, probe = client.request("POST", "/jobs",
                                   {"duration_seconds": 1.0, "physical_cores": 1,
                                    "name": f"probe-after-cancel-{i}"})
        rep.check(f"{label}: 取消后探针作业提交 201", st == 201, f"status={st}")
        pdone = client.wait_terminal(probe["id"], timeout=45)
        rep.check(f"{label}: 探针作业 succeeded 且 ops>0（腾核可用）",
                  pdone["state"] == "succeeded" and (pdone.get("ops_per_second") or 0) > 0,
                  f"state={pdone['state']} ops/s={pdone.get('ops_per_second')} "
                  f"reason={pdone.get('failure_reason')} cpus={pdone.get('bound_cpus')}")
        print(f"  >> {label} probe cpus={pdone.get('bound_cpus')} "
              f"ops/s={pdone.get('ops_per_second')}")

    time.sleep(0.8)  # let process-group teardown settle
    leftovers = find_bench_workers()
    rep.check("系统中无残留 app.bench_worker 子进程", not leftovers,
              f"leftovers={leftovers[:5]}")
    print(f"\n== 4b. 启动闸门竞态确定性证据: {race_wins}/{iterations} 轮在开闸前取消 ==")
    return race_wins


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--cancel-iterations", type=int, default=2)
    ap.add_argument("--report", default=None)
    ap.add_argument(
        "--require-smt-switch",
        action="store_true",
        help="要求服务端设置 SMT_SWITCH_DELAY_MS>0，并执行换段取消用例",
    )
    args = ap.parse_args()

    client = Client(args.base_url)
    rep = Report()
    print(f"Self-test against {args.base_url}  (python {sys.version.split()[0]})")

    health = client.wait_health()
    print(f"health: {json.dumps(health, ensure_ascii=False)}")

    check_docs_html(client, rep)
    check_api_surface(client, rep)  # openapi + health + 404

    status, topo = client.request("GET", "/api/topology", timeout=10)
    if status != 200:
        print(f"FATAL: topology endpoint {status}: {topo}")
        return 2
    core_map, node_eligible = topology_maps(topo)
    E = max(node_eligible.values(), default=0)
    affinity = set(topo["service_affinity_cpus"])
    online = set(topo["online_cpus"])
    print(f"topology: online={len(online)} cpus affinity={len(affinity)} cpus "
          f"eligible_total={topo['eligible_whole_core_total']} "
          f"per_node={node_eligible}")
    for node in topo["nodes"]:
        print(f"  NUMA{node['numa_node']}: {node['physical_cores']} cores, "
              f"{node['eligible_whole_cores']} eligible, {node['free_whole_cores']} free")
        for core in node["cores"]:
            sib = ",".join(str(c) for c in core["logical_cpus"])
            tag = "allocatable" if any(
                ic["numa_node"] == node["numa_node"]
                and ic["core_id"] == core["core_id"]
                for ic in topo.get("ineligible_cores", [])
            ) is False else "INELIGIBLE"
            print(f"    - pkg{core['package_id']} core{core['core_id']} "
                  f"logical_cpus=[{sib}] {tag}")
    for inc in topo.get("ineligible_cores", []):
        print(f"  INELIGIBLE core NUMA{inc['numa_node']}/pkg{inc['package_id']}"
              f"/core{inc['core_id']} cpus={inc['logical_cpus']}: {inc['reason']}")

    if E < 1:
        rep.check("至少存在 1 个可分配整核（否则无法做分核自测）", False,
                  "服务亲和掩码下没有完整整核；请用包含完整兄弟线程的 cpuset 启动")
        passed, failed = rep.summary()
        print(f"\nSUMMARY: {passed} passed, {failed} failed")
        return 1

    test_concurrent(client, topo, core_map, affinity, online, E, rep)
    test_queue(client, E, rep)
    test_rejection(client, E, rep)
    test_cancel_race(client, E, args.cancel_iterations, rep)
    test_smt_comparison(client, topo, core_map, affinity, online, rep)
    if args.require_smt_switch:
        test_smt_switch_cancel(client, rep, E)

    passed, failed = rep.summary()
    elapsed = time.time() - rep.started
    print(f"\n{'='*68}\nSELF-TEST SUMMARY: {passed} passed, {failed} failed, "
          f"elapsed {elapsed:.1f}s")
    if args.report:
        report_path = Path(args.report)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(json.dumps(
            {"base_url": args.base_url, "elapsed_seconds": elapsed,
             "passed": passed, "failed": failed, "checks": rep.checks},
            ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"report written to {args.report}")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
