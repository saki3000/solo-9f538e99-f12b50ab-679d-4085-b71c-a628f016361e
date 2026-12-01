"""Job lifecycle management and whole-core scheduling.

Concurrency model
-----------------
Everything runs in one asyncio event loop (uvicorn runs a single worker).
Core allocation / queue mutation are synchronous sections, so the scheduler
and HTTP handlers never race inside an allocation.  Each job owns one
benchmark child process (spawned in its own process group) and a runner task
that drives:

    queued -> starting (cores reserved, child spawned, affinity bound and
             verified, start gate closed) -> running (GO sent)
          -> succeeded | failed | cancelled

Invariants enforced here:

* A job is only ever assigned whole cores from ONE NUMA node, and only cores
  whose full sibling set lies inside the service affinity mask.
* The benchmark is told to start (``GO``) only after ``sched_setaffinity``
  succeeded and was read back equal to the requested mask, and after a final
  cancellation check.
* Cancellation accepted while ``starting`` sets a flag/event; the gate is
  never opened afterwards (the startup delay loop and the post-bind checkpoint
  both observe it).
* Cores stay reserved until the child has been signalled (SIGTERM then
  SIGKILL), exited and been reaped via ``proc.wait()``.  Only then is the
  lease returned to the allocator and the scheduler woken.
* The queue is scanned in submission order but *any* job that currently fits
  the free cores is dispatched; a head job that cannot fit does not block
  smaller jobs behind it.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import settings
from .models import JobOut
from .topology import CoreLease, CoreAllocator, Topology, discover_topology

logger = logging.getLogger("cpu_sched.manager")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TERMINAL_STATES = {"succeeded", "cancelled", "failed"}


class BindError(RuntimeError):
    """Raised when spawning or affinity-binding the benchmark child fails."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


@dataclass
class SmtState:
    """Mutable state of an SMT comparison job (two sequential phases)."""

    primary_cpu: int
    sibling_cpu: int
    solo_result: dict[str, Any] | None = None
    parallel_result: dict[str, Any] | None = None
    comparison: dict[str, Any] | None = None


@dataclass
class Job:
    id: str
    duration_seconds: float
    physical_cores: int
    name: str | None = None
    kind: str = "benchmark"  # "benchmark" | "smt_comparison"
    state: str = "queued"
    cancel_event: asyncio.Event = field(default_factory=asyncio.Event)
    cancel_requested: bool = False
    lease: CoreLease | None = None
    proc: asyncio.subprocess.Process | None = None
    pid: int | None = None
    ops_per_second: float | None = None
    total_operations: int | None = None
    elapsed_seconds: float | None = None
    result: dict[str, Any] | None = None
    smt: SmtState | None = None
    failure_reason: str | None = None
    created_at: str = field(default_factory=_now_iso)
    started_at: str | None = None
    finished_at: str | None = None
    events: list[dict[str, Any]] = field(default_factory=list)

    def add_event(self, event: str, detail: dict[str, Any] | None = None) -> None:
        self.events.append({"ts": time.time(), "event": event, "detail": detail or {}})
        logger.info("job=%s %s %s", self.id, event, detail or "")


class JobManager:
    def __init__(self, topology: Topology | None = None) -> None:
        self.topology = topology or discover_topology()
        self.allocator = CoreAllocator(self.topology)
        self._jobs: dict[str, Job] = {}
        self._queue: list[str] = []
        self._wake = asyncio.Event()
        self._scheduler_task: asyncio.Task | None = None
        self._runner_tasks: set[asyncio.Task] = set()
        self._closing = False

    # ------------------------------------------------------------------ lifespan
    async def start(self) -> None:
        self._scheduler_task = asyncio.create_task(self._scheduler_loop(), name="scheduler")
        logger.info(
            "scheduler started: online=%s affinity=%s eligible_whole_cores=%d nodes=%s",
            sorted(self.topology.online_cpus),
            sorted(self.topology.affinity_cpus),
            self.topology.eligible_core_total,
            {n: len(c) for n, c in self.topology.eligible.items()},
        )

    async def aclose(self) -> None:
        self._closing = True
        self._wake.set()
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            try:
                await self._scheduler_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        for job in self._jobs.values():
            if job.state not in TERMINAL_STATES:
                job.cancel_requested = True
                job.cancel_event.set()
        if self._runner_tasks:
            await asyncio.wait_for(
                asyncio.gather(*list(self._runner_tasks), return_exceptions=True),
                timeout=max(15.0, settings.cancel_grace_seconds + 10.0),
            )

    # ------------------------------------------------------------------ queries
    def get(self, job_id: str) -> Job:
        try:
            return self._jobs[job_id]
        except KeyError as exc:
            raise KeyError(job_id) from exc

    def list_jobs(self) -> list[Job]:
        return [self._jobs[jid] for jid in reversed(self._jobs)]

    def counts(self) -> tuple[int, int]:
        active = sum(1 for j in self._jobs.values() if j.state in {"starting", "running"})
        queued = sum(1 for j in self._jobs.values() if j.state == "queued")
        return active, queued

    def topology_out(self) -> dict[str, Any]:
        free = self.allocator.free_snapshot()
        smt2_eligible = self.topology.smt2_eligible()
        smt2_free = self.allocator.smt2_free()
        nodes = []
        for node, cores in sorted(self.topology.nodes.items()):
            nodes.append(
                {
                    "numa_node": node,
                    "physical_cores": len(cores),
                    "eligible_whole_cores": len(self.topology.eligible.get(node, [])),
                    "free_whole_cores": len(free.get(node, [])),
                    "smt2_eligible_whole_cores": len(smt2_eligible.get(node, [])),
                    "smt2_free_whole_cores": len(smt2_free.get(node, set())),
                    "cores": [c.to_dict() for c in cores],
                }
            )
        return {
            "online_cpus": sorted(self.topology.online_cpus),
            "service_affinity_cpus": sorted(self.topology.affinity_cpus),
            "eligible_whole_core_total": self.topology.eligible_core_total,
            "smt2_eligible_whole_core_total": self.topology.smt2_core_total,
            "nodes": nodes,
            "ineligible_cores": self.topology.ineligible,
        }

    def to_out(self, job: Job, include_events: bool = False) -> JobOut:
        from .models import AllocatedCore, JobEvent

        cores = [AllocatedCore(**c.to_dict()) for c in job.lease.cores] if job.lease else []
        return JobOut(
            id=job.id,
            kind=job.kind,  # type: ignore[arg-type]
            name=job.name,
            duration_seconds=job.duration_seconds,
            physical_cores=job.physical_cores,
            state=job.state,  # type: ignore[arg-type]
            cancel_requested=job.cancel_requested,
            numa_node=job.lease.numa_node if job.lease else None,
            allocated_cores=cores,
            bound_cpus=job.lease.cpus if job.lease else [],
            pid=job.pid,
            ops_per_second=job.ops_per_second,
            total_operations=job.total_operations,
            elapsed_seconds=job.elapsed_seconds,
            smt_comparison=self._build_smt_out(job),
            failure_reason=job.failure_reason,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            events=[JobEvent(**e) for e in job.events] if include_events else [],
        )

    @staticmethod
    def _build_smt_out(job: Job) -> dict[str, Any] | None:
        if job.kind != "smt_comparison" or job.smt is None or job.smt.comparison is None:
            return None
        return job.smt.comparison

    # ------------------------------------------------------------------ submit
    def create_job(self, duration_seconds: float, physical_cores: int,
                   name: str | None = None) -> Job:
        if len(self._jobs) >= settings.max_jobs:
            raise RuntimeError(f"作业记录数已达上限 {settings.max_jobs}，请先清理历史作业")
        job = Job(
            id=uuid.uuid4().hex[:12],
            duration_seconds=float(duration_seconds),
            physical_cores=int(physical_cores),
            name=name,
        )
        self._jobs[job.id] = job
        self._queue.append(job.id)
        job.add_event(
            "accepted",
            {
                "duration_seconds": job.duration_seconds,
                "physical_cores": job.physical_cores,
                "name": job.name,
            },
        )
        self._wake.set()
        return job

    def create_smt_job(self, duration_seconds: float,
                       name: str | None = None) -> Job:
        """Submit an SMT sibling-thread comparison job (one SMT2 whole core).

        Capacity refusal (no eligible 2-thread core exists anywhere) is raised
        to the caller as a ``RuntimeError`` so the HTTP layer answers 422 with
        the reason.  When the capacity exists but every such core is busy, the
        job is queued like any other job.
        """
        if len(self._jobs) >= settings.max_jobs:
            raise RuntimeError(f"作业记录数已达上限 {settings.max_jobs}，请先清理历史作业")
        if not self.allocator.smt2_capacity_exists():
            raise RuntimeError(self.allocator.smt2_capacity_report())
        job = Job(
            id=uuid.uuid4().hex[:12],
            duration_seconds=float(duration_seconds),
            physical_cores=1,
            name=name,
            kind="smt_comparison",
        )
        self._jobs[job.id] = job
        self._queue.append(job.id)
        job.add_event(
            "accepted",
            {
                "kind": "smt_comparison",
                "duration_seconds": job.duration_seconds,
                "physical_cores": 1,
                "name": job.name,
            },
        )
        self._wake.set()
        return job

    # ------------------------------------------------------------------ cancel
    def request_cancel(self, job_id: str) -> tuple[Job, bool]:
        job = self.get(job_id)
        if job.state in TERMINAL_STATES:
            return job, False
        if not job.cancel_requested:
            job.add_event("cancel_requested", {"from_state": job.state})
        job.cancel_requested = True
        job.cancel_event.set()
        if job.state == "queued":
            # Never allocated anything: settle immediately and drop the queue
            # entry so the scheduler cannot dispatch it later.
            try:
                self._queue.remove(job.id)
            except ValueError:
                pass
            job.state = "cancelled"
            job.finished_at = _now_iso()
            job.failure_reason = "作业在排队等待阶段被取消：未分配整核、未启动跑分"
            job.add_event("cancelled_while_queued")
            job.add_event("terminal", {"state": "cancelled"})
            self._wake.set()
        return job, True

    # ------------------------------------------------------------------ scheduler
    async def _scheduler_loop(self) -> None:
        while not self._closing:
            try:
                await asyncio.wait_for(self._wake.wait(),
                                       timeout=settings.scheduler_tick_seconds)
            except asyncio.TimeoutError:
                pass
            self._wake.clear()
            try:
                self._schedule_pending()
            except Exception:  # noqa: BLE001 - scheduler must survive
                logger.exception("scheduler scan failed")

    def _schedule_pending(self) -> None:
        """One scan of the queue; dispatch every job that currently fits."""
        pending = list(self._queue)
        self._queue.clear()
        for job_id in pending:
            job = self._jobs.get(job_id)
            if job is None or job.state != "queued":
                continue
            if job.cancel_requested:
                job.state = "cancelled"
                job.finished_at = _now_iso()
                job.failure_reason = "取消已受理，作业不再派工"
                job.add_event("terminal", {"state": "cancelled"})
                continue

            if job.kind == "smt_comparison":
                self._dispatch_smt(job)
                continue

            n = job.physical_cores
            if not self.allocator.capacity_exists(n):
                # The request can never be assembled from eligible whole cores
                # on any single NUMA node -> reject dispatch with a reason.
                job.state = "failed"
                job.failure_reason = self.allocator.capacity_report(n)
                job.finished_at = _now_iso()
                job.add_event("dispatch_rejected", {"reason": job.failure_reason})
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
                continue

            lease = self.allocator.allocate(job_id, n)
            if lease is None:
                # Cores are busy right now; stay queued.  Later jobs are still
                # scanned so smaller jobs with enough free cores can start.
                self._queue.append(job_id)
                continue

            job.lease = lease
            job.state = "starting"
            job.add_event("cores_allocated", lease.to_dict())
            task = asyncio.create_task(self._run_job(job_id), name=f"job-{job_id}")
            self._runner_tasks.add(task)
            task.add_done_callback(self._runner_tasks.discard)

    def _dispatch_smt(self, job: Job) -> None:
        """Capacity/queueing rules specific to an SMT comparison job."""
        if not self.allocator.smt2_capacity_exists():
            # Defensive: create_smt_job normally refuses this up front.
            job.state = "failed"
            job.failure_reason = self.allocator.smt2_capacity_report()
            job.finished_at = _now_iso()
            job.add_event("dispatch_rejected", {"reason": job.failure_reason})
            job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
            return
        lease = self.allocator.allocate_smt2_core(job.id)
        if lease is None:
            # Eligible SMT2 cores exist but all are currently held -> queue.
            self._queue.append(job.id)
            return
        core = lease.cores[0]
        primary, sibling = sorted(core.logical_cpus)[:2]
        job.lease = lease
        job.smt = SmtState(primary_cpu=primary, sibling_cpu=sibling)
        job.state = "starting"
        job.add_event("cores_allocated", lease.to_dict())
        job.add_event(
            "smt_core_assigned",
            {
                "core": core.to_dict(),
                "primary_logical_cpu": primary,
                "sibling_logical_cpu": sibling,
            },
        )
        task = asyncio.create_task(self._run_job(job.id), name=f"smt-{job.id}")
        self._runner_tasks.add(task)
        task.add_done_callback(self._runner_tasks.discard)

    # ------------------------------------------------------------------ runner
    async def _run_job(self, job_id: str) -> None:
        job = self._jobs[job_id]
        try:
            if job.kind == "smt_comparison":
                await self._execute_smt(job)
            else:
                await self._execute_job(job)
        except asyncio.CancelledError:
            job.add_event("runner_task_cancelled")
            raise
        except Exception as exc:  # noqa: BLE001
            logger.exception("job %s failed with unexpected error", job_id)
            if job.state not in TERMINAL_STATES:
                job.state = "failed"
                job.failure_reason = f"调度器内部错误: {type(exc).__name__}: {exc}"
                job.finished_at = _now_iso()
                job.add_event("terminal", {"state": "failed", "reason": job.failure_reason})
        finally:
            # THE release point: kill if needed, wait for the child to exit and
            # be reaped, and only then return the cores to the pool.
            await self._reap_and_release(job)
            self._wake.set()

    async def _execute_job(self, job: Job) -> None:
        assert job.lease is not None
        cpus = job.lease.cpus
        try:
            proc, stdout_task, stderr_task = await self._spawn_bound_child(job, cpus)
        except BindError as exc:
            job.state = "failed"
            job.failure_reason = str(exc)
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": str(exc)})
            return
        job.proc = proc

        # ---- cancellable startup window (gate still closed) ----
        if await self._startup_gate_cancelled(job):
            # Terminal state is settled by _reap_and_release in _run_job's
            # finally, AFTER kill -> reap -> release; so a poller never sees
            # 'cancelled' while the cores are still reserved.
            job.failure_reason = (
                "取消在启动阶段受理：绑核虽已就绪，开始闸门未开启，跑分未派发"
            )
            job.add_event("cancel_before_gate", {"bound_cpus": cpus})
            return

        # ---- open the gate: benchmark may start now ----
        try:
            assert proc.stdin is not None
            proc.stdin.write(b"GO\n")
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError, RuntimeError) as exc:
            job.add_event("gate_write_error", {"error": repr(exc)})
        job.add_event("start_gate_opened", {"pid": proc.pid})
        job.state = "running"
        job.started_at = _now_iso()
        job.add_event(
            "benchmark_running",
            {"bound_cpus": cpus, "duration_seconds": job.duration_seconds},
        )

        # ---- run until the benchmark exits or cancel is accepted ----
        exited = await self._wait_exit_or_cancel(proc, job.cancel_event)

        if job.cancel_requested and not exited:
            job.failure_reason = "作业运行中被取消，基准进程组将被终止并回收"
            job.add_event("cancel_during_run", {"pid": proc.pid})
            # The finally block performs SIGTERM/SIGKILL + reap + release and
            # then settles job.state = cancelled.
            return

        stdout_text, stderr_text = await self._drain_outputs(stdout_task, stderr_task)

        if job.cancel_requested:
            # Cancel raced with natural exit; the accepted cancel wins the
            # terminal state, which the finally settles after reaping.
            job.failure_reason = job.failure_reason or "作业结束时刻取消已受理"
            job.add_event("cancel_after_exit_race", {"returncode": proc.returncode})
            return

        rc = proc.returncode
        if rc is not None and rc != 0:
            reason = self._failure_reason_from_output(rc, stderr_text, stdout_text)
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("benchmark_exited", {"returncode": rc})
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        result = self._parse_result_line(stdout_text)
        if result is None:
            tail = self._tail(stderr_text, 2000)
            reason = "基准子进程已退出但未返回有效的结果行"
            if tail:
                reason += f"；stderr 摘要: {tail}"
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return

        job.result = result
        job.total_operations = int(result.get("total_operations") or 0)
        job.ops_per_second = float(result.get("ops_per_second") or 0.0)
        job.elapsed_seconds = float(result.get("wall_elapsed_seconds") or 0.0)
        warnings = result.get("warnings") or []
        if warnings:
            job.add_event("benchmark_warnings", {"warnings": warnings})
        job.state = "succeeded"
        job.finished_at = _now_iso()
        job.add_event(
            "benchmark_finished",
            {
                "returncode": rc,
                "ops_per_second": job.ops_per_second,
                "total_operations": job.total_operations,
                "elapsed_seconds": job.elapsed_seconds,
                "logical_cpus": result.get("logical_cpus"),
            },
        )
        job.add_event("terminal", {"state": "succeeded"})

    # ------------------------------------------------- SMT comparison runner
    async def _execute_smt(self, job: Job) -> None:
        """Drive the two phases of an SMT sibling-thread comparison.

        The reserved whole core (exactly two online logical CPUs) stays leased
        for the whole job, including the phase switch.  A failure or an
        accepted cancellation in either phase -- or at the switch -- settles
        the job without ever publishing a comparison result.
        """
        assert job.lease is not None and job.smt is not None
        primary = job.smt.primary_cpu
        sibling = job.smt.sibling_cpu
        job.add_event(
            "smt_phase_plan",
            {
                "primary_logical_cpu": primary,
                "sibling_logical_cpu": sibling,
                "solo_cpus": [primary],
                "parallel_cpus": [primary, sibling],
                "duration_seconds": job.duration_seconds,
            },
        )

        # ---- phase 1: only the primary hardware thread runs ----
        job.add_event("smt_solo_phase_start", {"bound_cpus": [primary]})
        solo = await self._run_smt_phase(job, phase="solo", cpus=[primary])
        if solo is None:
            return  # failed or cancelled; terminal state already settled
        self._fail_on_worker_warnings(job, "solo", solo)
        if job.state in TERMINAL_STATES:
            return
        job.smt.solo_result = solo
        job.add_event(
            "smt_solo_phase_finished",
            {
                "bound_cpus": [primary],
                "ops_per_second": self._per_cpu_ops(solo, primary),
            },
        )

        # ---- phase switch checkpoint: cancel here must stop phase 2 ----
        job.add_event("smt_phase_switch", {"from": "solo", "to": "parallel"})
        if await self._smt_switch_cancelled(job):
            job.failure_reason = (
                "换段时取消已受理：第二段（双线程并行）不再启动，不发布对照成绩"
            )
            job.add_event("smt_cancel_at_switch", {"sibling_logical_cpu": sibling})
            return

        # ---- phase 2: both sibling hardware threads run in parallel ----
        job.add_event("smt_parallel_phase_start",
                      {"bound_cpus": [primary, sibling]})
        parallel = await self._run_smt_phase(
            job, phase="parallel", cpus=[primary, sibling])
        if parallel is None:
            return
        self._fail_on_worker_warnings(job, "parallel", parallel)
        if job.state in TERMINAL_STATES:
            return
        job.smt.parallel_result = parallel
        job.add_event(
            "smt_parallel_phase_finished",
            {
                "bound_cpus": [primary, sibling],
                "primary_ops_per_second": self._per_cpu_ops(parallel, primary),
                "sibling_ops_per_second": self._per_cpu_ops(parallel, sibling),
            },
        )

        self._publish_smt_result(job)

    async def _run_smt_phase(self, job: Job, phase: str,
                             cpus: list[int]) -> dict[str, Any] | None:
        """Run one benchmark child for an SMT phase; return its result dict.

        Returns ``None`` after settling the job terminal when the phase fails
        or is cancelled (in which case no comparison result is published).
        """
        try:
            proc, stdout_task, stderr_task = await self._spawn_bound_child(job, cpus)
        except BindError as exc:
            job.state = "failed"
            job.failure_reason = f"SMT 对照 {phase} 段绑核/启动失败: {exc}"
            job.finished_at = _now_iso()
            job.add_event("terminal",
                          {"state": "failed", "reason": job.failure_reason})
            return None

        if await self._startup_gate_cancelled(job):
            job.failure_reason = (
                f"SMT 对照 {phase} 段取消在启动阶段受理：开始闸门未开启，"
                "该段跑分未派发，不发布对照成绩"
            )
            job.add_event("cancel_before_gate", {"phase": phase, "bound_cpus": cpus})
            return None

        try:
            assert proc.stdin is not None
            proc.stdin.write(b"GO\n")
            await proc.stdin.drain()
            proc.stdin.close()
        except (BrokenPipeError, ConnectionResetError, RuntimeError) as exc:
            job.add_event("gate_write_error", {"phase": phase, "error": repr(exc)})
        job.add_event("start_gate_opened", {"phase": phase, "pid": proc.pid})
        job.state = "running"
        if job.started_at is None:
            job.started_at = _now_iso()
        job.add_event("benchmark_running",
                      {"phase": phase, "bound_cpus": cpus,
                       "duration_seconds": job.duration_seconds})

        exited = await self._wait_exit_or_cancel(proc, job.cancel_event)
        if job.cancel_requested and not exited:
            job.failure_reason = (
                f"SMT 对照 {phase} 段运行中被取消：基准进程组将被终止并回收，"
                "不发布对照成绩"
            )
            job.add_event("cancel_during_run", {"phase": phase, "pid": proc.pid})
            return None

        stdout_text, stderr_text = await self._drain_outputs(stdout_task, stderr_task)

        if job.cancel_requested:
            job.failure_reason = job.failure_reason or (
                f"SMT 对照 {phase} 段结束时刻取消已受理，不发布对照成绩"
            )
            job.add_event("cancel_after_exit_race",
                          {"phase": phase, "returncode": proc.returncode})
            return None

        rc = proc.returncode
        if rc is not None and rc != 0:
            reason = f"SMT 对照 {phase} 段基准子进程异常退出（returncode={rc}）"
            tail = self._tail(stderr_text, 1500)
            if tail:
                reason += f"；stderr: {tail}"
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("benchmark_exited", {"phase": phase, "returncode": rc})
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return None

        result = self._parse_result_line(stdout_text)
        if result is None:
            reason = f"SMT 对照 {phase} 段基准子进程已退出但未返回有效的结果行"
            tail = self._tail(stderr_text, 2000)
            if tail:
                reason += f"；stderr 摘要: {tail}"
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return None
        job.add_event("benchmark_exited",
                      {"phase": phase, "returncode": rc, "bound_cpus": cpus})
        return result

    def _fail_on_worker_warnings(self, job: Job, phase: str,
                                 result: dict[str, Any]) -> None:
        """A phase where any per-CPU worker misbehaved is a failed phase."""
        warnings = result.get("warnings") or []
        if warnings:
            reason = (f"SMT 对照 {phase} 段基准 worker 报告错误，"
                      f"对照成绩不可信: {'; '.join(map(str, warnings))[:1500]}")
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("benchmark_warnings", {"phase": phase, "warnings": warnings})
            job.add_event("terminal", {"state": "failed", "reason": reason})

    @staticmethod
    def _per_cpu_ops(result: dict[str, Any], cpu: int) -> float | None:
        # The worker's result line names the per-CPU count "operations".
        for item in result.get("per_cpu", []):
            if int(item.get("cpu")) == cpu and "operations" in item:
                return float(item.get("operations", 0)) / max(
                    float(item.get("elapsed_seconds") or 0.0), 1e-9)
        return None

    def _publish_smt_result(self, job: Job) -> None:
        assert job.smt is not None and job.lease is not None
        assert job.smt.solo_result is not None and job.smt.parallel_result is not None
        smt = job.smt
        primary = smt.primary_cpu
        sibling = smt.sibling_cpu

        def phase_out(phase: str, result: dict[str, Any]) -> dict[str, Any]:
            stats = []
            for item in sorted(
                (x for x in result.get("per_cpu", []) if "operations" in x),
                key=lambda x: int(x["cpu"]),
            ):
                elapsed = max(float(item.get("elapsed_seconds") or 0.0), 1e-9)
                stats.append({
                    "logical_cpu": int(item["cpu"]),
                    "ops_per_second": round(int(item["operations"]) / elapsed, 3),
                    "operations": int(item["operations"]),
                    "elapsed_seconds": round(float(item["elapsed_seconds"]), 6),
                })
            return {
                "phase": phase,
                "bound_cpus": list(result.get("logical_cpus") or []),
                "duration_seconds": float(
                    result.get("duration_requested_seconds") or job.duration_seconds),
                "wall_elapsed_seconds": float(
                    result.get("wall_elapsed_seconds") or 0.0),
                "cpu_stats": stats,
            }

        solo_out = phase_out("solo", smt.solo_result)
        parallel_out = phase_out("parallel", smt.parallel_result)
        solo_ops = self._per_cpu_ops(smt.solo_result, primary)
        parallel_ops = self._per_cpu_ops(smt.parallel_result, primary)
        if solo_ops is None or parallel_ops is None:
            reason = (
                "SMT 对照结果缺少被比较逻辑 CPU 的逐 CPU 成绩："
                f"primary={primary} solo={solo_ops} parallel={parallel_ops}"
            )
            job.state = "failed"
            job.failure_reason = reason
            job.finished_at = _now_iso()
            job.add_event("terminal", {"state": "failed", "reason": reason})
            return
        change_pct = round(
            (parallel_ops - solo_ops) / solo_ops * 100.0, 2
        ) if solo_ops > 0 else 0.0

        comparison = {
            "core": job.lease.cores[0].to_dict(),
            "primary_logical_cpu": primary,
            "sibling_logical_cpu": sibling,
            "solo": solo_out,
            "parallel": parallel_out,
            "solo_ops_per_second": round(solo_ops, 3),
            "parallel_ops_per_second": round(parallel_ops, 3),
            "change_percent": change_pct,
            "published": True,
        }
        smt.comparison = comparison
        # SMT comparison jobs deliberately leave the aggregate job-level
        # ops_per_second empty: the per-thread numbers live in smt_comparison.
        job.state = "succeeded"
        job.finished_at = _now_iso()
        job.add_event("smt_comparison_published", {
            "primary_logical_cpu": primary,
            "sibling_logical_cpu": sibling,
            "solo_ops_per_second": comparison["solo_ops_per_second"],
            "parallel_ops_per_second": comparison["parallel_ops_per_second"],
            "change_percent": change_pct,
        })
        job.add_event("terminal", {"state": "succeeded"})

    async def _smt_switch_cancelled(self, job: Job) -> bool:
        """Cancellation checkpoint (with optional delay) at the phase switch."""
        if job.cancel_event.is_set():
            return True
        delay = settings.smt_switch_delay_seconds
        if delay <= 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(job.cancel_event.wait(),
                                       timeout=min(0.02, remaining))
                return True
            except asyncio.TimeoutError:
                continue

    # ----------------------------------------------------- shared spawn/bind
    async def _spawn_bound_child(
        self, job: Job, cpus: list[int]
    ) -> tuple[asyncio.subprocess.Process, asyncio.Task, asyncio.Task]:
        """Spawn one bench_worker child, bind it to ``cpus`` and verify.

        No benchmark code runs until the caller opens the stdin gate.  Pipe
        reader tasks are returned so output can be drained after exit.
        Raises :class:`BindError` (after signalling the group) on spawn/bind
        failure.
        """
        cmd = [
            sys.executable,
            "-m",
            "app.bench_worker",
            "--duration",
            f"{job.duration_seconds:g}",
            "--cpus",
            ",".join(str(c) for c in cpus),
        ]
        job.add_event("child_spawning", {"command": cmd, "cwd": str(PROJECT_ROOT)})
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(PROJECT_ROOT),
                start_new_session=True,  # own process group for group kill
                env={**os.environ, "PYTHONUNBUFFERED": "1"},
            )
        except OSError as exc:
            raise BindError(f"启动内置基准子进程失败: {exc!r}") from exc

        job.proc = proc
        job.pid = proc.pid
        job.add_event("child_spawned", {"pid": proc.pid, "bound_cpus_request": cpus})

        # ---- bind the child BEFORE any benchmark code is allowed to run ----
        try:
            os.sched_setaffinity(proc.pid, set(cpus))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核失败 sched_setaffinity(pid={proc.pid}, cpus={cpus}): {exc}"
            ) from exc
        try:
            actual = sorted(os.sched_getaffinity(proc.pid))
        except OSError as exc:
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(f"绑核校验失败 sched_getaffinity(pid={proc.pid}): {exc}") from exc
        if actual != sorted(cpus):
            self._signal_group(proc, signal.SIGTERM)
            raise BindError(
                f"绑核校验不一致: 期望逻辑CPU {sorted(cpus)}，子进程实际掩码 {actual}"
            )
        job.add_event(
            "affinity_bound",
            {"pid": proc.pid, "bound_cpus": actual, "verified": True},
        )

        # Drain pipes concurrently so a verbose child can never block.
        stdout_task = asyncio.create_task(proc.stdout.read())  # type: ignore[union-attr]
        stderr_task = asyncio.create_task(proc.stderr.read())  # type: ignore[union-attr]
        return proc, stdout_task, stderr_task

    async def _startup_gate_cancelled(self, job: Job) -> bool:
        """Check cancellation at the post-bind / pre-GO checkpoint and during
        the optional configurable startup delay."""
        if job.cancel_event.is_set():
            return True
        delay = settings.startup_gate_delay_seconds
        if delay <= 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + delay
        while True:
            remaining = deadline - loop.time()
            if remaining <= 0:
                return False
            try:
                await asyncio.wait_for(job.cancel_event.wait(),
                                       timeout=min(0.02, remaining))
                return True  # cancel event became set
            except asyncio.TimeoutError:
                continue

    @staticmethod
    async def _wait_exit_or_cancel(proc: asyncio.subprocess.Process,
                                   cancel_event: asyncio.Event) -> bool:
        """Return True if the child exited first, False if cancel fired first."""
        exit_task = asyncio.create_task(proc.wait())
        cancel_task = asyncio.create_task(cancel_event.wait())
        try:
            done, _pending = await asyncio.wait(
                {exit_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED
            )
            return exit_task in done and proc.returncode is not None
        finally:
            for task in (exit_task, cancel_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(exit_task, cancel_task, return_exceptions=True)

    async def _drain_outputs(self, stdout_task: asyncio.Task,
                             stderr_task: asyncio.Task) -> tuple[str, str]:
        try:
            stdout_b = await asyncio.wait_for(
                stdout_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stdout_b = b""
        try:
            stderr_b = await asyncio.wait_for(
                stderr_task, timeout=settings.output_drain_timeout_seconds)
        except asyncio.TimeoutError:
            stderr_b = b""
        return (
            stdout_b.decode("utf-8", errors="replace") if stdout_b else "",
            stderr_b.decode("utf-8", errors="replace") if stderr_b else "",
        )

    # ------------------------------------------------------------------ reap
    def _signal_group(self, proc: asyncio.subprocess.Process, sig: int) -> None:
        try:
            os.killpg(proc.pid, sig)
            return
        except ProcessLookupError:
            return
        except OSError:
            pass
        try:
            proc.send_signal(sig)
        except Exception:  # noqa: BLE001
            logger.debug("send_signal(%s) failed for pid %s", sig, proc.pid)

    async def _reap_and_release(self, job: Job) -> None:
        proc = job.proc
        if proc is not None:
            if proc.returncode is None:
                self._signal_group(proc, signal.SIGTERM)
                try:
                    await asyncio.wait_for(
                        proc.wait(), timeout=settings.cancel_grace_seconds)
                except asyncio.TimeoutError:
                    job.add_event("kill_escalation", {"signal": "SIGKILL"})
                    self._signal_group(proc, signal.SIGKILL)
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=10.0)
                    except asyncio.TimeoutError:
                        logger.error(
                            "job %s child pid %s still alive after SIGKILL",
                            job.id, proc.pid,
                        )
            # proc.wait() has returned => the direct child is exited and
            # reaped by the event-loop child watcher.
            job.add_event(
                "child_reaped",
                {"pid": proc.pid, "returncode": proc.returncode},
            )

        if job.lease is not None and not job.lease.released:
            cpus = job.lease.cpus
            node = job.lease.numa_node
            self.allocator.release(job.lease)
            job.add_event(
                "cores_released",
                {"numa_node": node, "bound_cpus": cpus},
            )

        # Settle the terminal state LAST, after the child has been reaped and
        # the lease returned to the allocator.  Normal success/failure paths
        # already set their terminal state inside _execute_job; cancellation
        # paths arrive here still active and are settled exactly now.
        if job.state not in TERMINAL_STATES:
            if job.cancel_requested:
                job.state = "cancelled"
                job.failure_reason = job.failure_reason or (
                    "作业被取消：基准进程组已终止并回收，所领整核已释放"
                )
            else:
                job.state = "failed"
                job.failure_reason = job.failure_reason or "作业结束但未记录终态"
            job.finished_at = _now_iso()
            job.add_event(
                "terminal",
                {"state": job.state, "reason": job.failure_reason},
            )
        elif job.finished_at is None:
            job.finished_at = _now_iso()

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _tail(text: str, limit: int = 2000) -> str:
        text = text.strip()
        if len(text) <= limit:
            return text
        return "..." + text[-limit:]

    def _failure_reason_from_output(self, rc: int, stderr_text: str,
                                    stdout_text: str) -> str:
        tail = self._tail(stderr_text, 1500)
        if not tail:
            result_hint = self._parse_result_line(stdout_text)
            if result_hint and result_hint.get("warnings"):
                tail = "; ".join(result_hint["warnings"])[:1500]
        reason = f"基准子进程异常退出（returncode={rc}）"
        if tail:
            reason += f"；stderr: {tail}"
        return reason

    @staticmethod
    def _parse_result_line(stdout_text: str) -> dict[str, Any] | None:
        for line in stdout_text.splitlines():
            line = line.strip()
            if line.startswith("BENCH_RESULT_JSON "):
                payload = line[len("BENCH_RESULT_JSON "):].strip()
                try:
                    data = json.loads(payload)
                except json.JSONDecodeError:
                    continue
                if isinstance(data, dict):
                    return data
        return None
