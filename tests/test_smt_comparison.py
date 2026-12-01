"""Unit / in-process tests for the SMT sibling-thread comparison job.

These tests build synthetic topologies (or a direct Topology object) but still
drive the real ``app.bench_worker`` children, so affinity binding, the start
gate, two-phase sequencing, phase-switch cancellation, reaping and whole-core
release are all exercised end to end inside one process.
"""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from app.config import settings
from app.manager import JobManager
from app.topology import PhysicalCore, Topology, discover_topology
from tests.fake_sysfs import build_pair_topology


def _pair_topology(root: Path) -> Topology:
    # Two SMT2 whole cores (0,1) and (2,3), one NUMA node.
    build_pair_topology(root, [(0, 1), (2, 3)])
    return discover_topology(root, affinity_cpus={0, 1, 2, 3})


def _single_thread_topology() -> Topology:
    # SMT disabled: two eligible one-thread "cores" -> no SMT2 core at all.
    cores = [
        PhysicalCore(numa_node=0, package_id=0, core_id=0, logical_cpus=(0,)),
        PhysicalCore(numa_node=0, package_id=0, core_id=1, logical_cpus=(2,)),
    ]
    return Topology(
        online_cpus=frozenset({0, 2}),
        affinity_cpus=frozenset({0, 2}),
        nodes={0: cores},
        eligible={0: cores},
        ineligible=[],
    )


class SmtTopologyTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_smt2_cores_detected(self) -> None:
        topo = _pair_topology(self.root)
        self.assertEqual(topo.smt2_core_total, 2)
        smt2 = topo.smt2_eligible()
        self.assertEqual([c.logical_cpus for c in smt2[0]], [(0, 1), (2, 3)])

    def test_single_thread_machine_has_no_smt2_core(self) -> None:
        topo = _single_thread_topology()
        self.assertEqual(topo.eligible_core_total, 2)
        self.assertEqual(topo.smt2_core_total, 0)

    def test_allocator_smt2_allocate_and_release(self) -> None:
        topo = _pair_topology(self.root)
        mgr = JobManager(topo)
        lease = mgr.allocator.allocate_smt2_core("smt-1")
        self.assertIsNotNone(lease)
        self.assertEqual(lease.cpus, [0, 1])  # deterministic lowest key
        # The only remaining SMT2 core can still be taken...
        lease2 = mgr.allocator.allocate_smt2_core("smt-2")
        self.assertIsNotNone(lease2)
        self.assertEqual(lease2.cpus, [2, 3])
        # ...then every SMT2 core is busy -> None means "queue".
        self.assertIsNone(mgr.allocator.allocate_smt2_core("smt-3"))
        mgr.allocator.release(lease)
        again = mgr.allocator.allocate_smt2_core("smt-4")
        self.assertIsNotNone(again)
        self.assertEqual(again.cpus, [0, 1])
        mgr.allocator.release(lease2)
        mgr.allocator.release(again)

    def test_no_smt2_capacity_report_explains_reason(self) -> None:
        mgr = JobManager(_single_thread_topology())
        report = mgr.allocator.smt2_capacity_report()
        self.assertIn("SMT", report)
        self.assertIn("整核", report)
        self.assertFalse(mgr.allocator.smt2_capacity_exists())


class SmtLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.topo = _pair_topology(root)
        self.mgr = JobManager(self.topo)

    async def asyncTearDown(self) -> None:
        self._tmp.cleanup()

    async def _gather_runners(self, timeout: float = 60.0) -> None:
        tasks = list(self.mgr._runner_tasks)
        if tasks:
            await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)

    async def test_create_smt_job_refused_when_no_smt2_core(self) -> None:
        mgr = JobManager(_single_thread_topology())
        with self.assertRaises(RuntimeError) as ctx:
            mgr.create_smt_job(duration_seconds=1.0)
        self.assertIn("SMT", str(ctx.exception))
        self.assertEqual(mgr._queue, [])

    async def test_full_smt_comparison_publishes_per_cpu_results(self) -> None:
        job = self.mgr.create_smt_job(duration_seconds=0.3, name="inproc-smt")
        self.assertEqual(job.kind, "smt_comparison")
        self.mgr._schedule_pending()
        self.assertEqual(job.state, "starting")
        self.assertIsNotNone(job.lease)
        self.assertEqual(job.lease.cpus, [0, 1])
        self.assertEqual((job.smt.primary_cpu, job.smt.sibling_cpu), (0, 1))

        await self._gather_runners()

        self.assertEqual(job.state, "succeeded",
                         msg=f"reason={job.failure_reason} events={[e['event'] for e in job.events]}")
        events = [e["event"] for e in job.events]
        for required in (
            "smt_core_assigned",
            "smt_solo_phase_start",
            "smt_solo_phase_finished",
            "smt_phase_switch",
            "smt_parallel_phase_start",
            "smt_parallel_phase_finished",
            "smt_comparison_published",
            "child_reaped",
            "cores_released",
            "terminal",
        ):
            self.assertIn(required, events)
        # Two gate openings, one per phase; the solo phase bound only cpu 0.
        self.assertEqual(events.count("start_gate_opened"), 2)

        comp = job.smt.comparison
        self.assertTrue(comp["published"])
        self.assertEqual(comp["primary_logical_cpu"], 0)
        self.assertEqual(comp["sibling_logical_cpu"], 1)
        self.assertEqual(comp["solo"]["bound_cpus"], [0])
        self.assertEqual(comp["parallel"]["bound_cpus"], [0, 1])
        self.assertEqual([s["logical_cpu"] for s in comp["solo"]["cpu_stats"]], [0])
        self.assertEqual(
            sorted(s["logical_cpu"] for s in comp["parallel"]["cpu_stats"]),
            [0, 1],
        )
        for stat in comp["solo"]["cpu_stats"] + comp["parallel"]["cpu_stats"]:
            self.assertGreater(stat["ops_per_second"], 0.0)
            self.assertGreater(stat["operations"], 0)
        self.assertGreater(comp["solo_ops_per_second"], 0.0)
        self.assertGreater(comp["parallel_ops_per_second"], 0.0)
        # change_percent is algebraically consistent with the two phase values.
        expected = round(
            (comp["parallel_ops_per_second"] - comp["solo_ops_per_second"])
            / comp["solo_ops_per_second"] * 100.0, 2)
        self.assertEqual(comp["change_percent"], expected)
        # The aggregate job-level metric stays empty for comparison jobs.
        self.assertIsNone(job.ops_per_second)
        # Whole core returned only after the last child was reaped.
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)
        ts_reap = max(e["ts"] for e in job.events if e["event"] == "child_reaped")
        ts_release = next(e["ts"] for e in job.events if e["event"] == "cores_released")
        self.assertLessEqual(ts_reap, ts_release + 1e-6)

    async def test_smt_queues_when_all_smt2_cores_held_then_runs(self) -> None:
        # A regular 2-core job holds every SMT2 whole core.
        holder = self.mgr.create_job(duration_seconds=1.0, physical_cores=2,
                                     name="holder")
        self.mgr._schedule_pending()
        self.assertIn(holder.state, ("starting", "running"))

        smt = self.mgr.create_smt_job(duration_seconds=0.3, name="waiting-smt")
        self.mgr._schedule_pending()
        self.assertEqual(smt.state, "queued")
        self.assertIsNone(smt.lease)

        # Once the holder finishes and releases the cores, a scan dispatches SMT.
        await self._gather_runners(timeout=60)
        self.mgr._schedule_pending()
        self.assertIn(smt.state, ("starting", "running"))
        await self._gather_runners()
        self.assertEqual(smt.state, "succeeded",
                         msg=f"reason={smt.failure_reason}")
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

    async def test_cancel_at_phase_switch_skips_parallel_and_publishes_nothing(
        self,
    ) -> None:
        job = self.mgr.create_smt_job(duration_seconds=0.3, name="switch-cancel")
        # Widen the phase-switch checkpoint so the cancel lands deterministically
        # between the solo and parallel phases.  Settings is a frozen dataclass,
        # so patch the property descriptor on the class rather than the field.
        with mock.patch.object(
            type(settings),
            "smt_switch_delay_seconds",
            new=property(lambda self: 0.4),
        ):
            self.mgr._schedule_pending()
            # Wait until the solo phase has finished and the job is parked at
            # the switch delay, then accept the cancel.
            seen_switch = False
            for _ in range(500):
                names = [e["event"] for e in job.events]
                if "smt_phase_switch" in names:
                    seen_switch = True
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(seen_switch, msg=[e["event"] for e in job.events])
            _j, accepted = self.mgr.request_cancel(job.id)
            self.assertTrue(accepted)
            await self._gather_runners()

        self.assertEqual(job.state, "cancelled")
        events = [e["event"] for e in job.events]
        self.assertIn("smt_solo_phase_finished", events)
        self.assertIn("smt_phase_switch", events)
        self.assertIn("smt_cancel_at_switch", events)
        # The parallel phase must never have started.
        self.assertNotIn("smt_parallel_phase_start", events)
        self.assertEqual(events.count("start_gate_opened"), 1)
        self.assertIsNone(job.smt.comparison)  # no comparison result published
        self.assertIsNone(job.smt.parallel_result)
        self.assertIsNotNone(job.smt.solo_result)  # solo ran, but is not published
        self.assertIn("child_reaped", events)
        self.assertIn("cores_released", events)
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)

    async def test_cancel_during_solo_phase_never_starts_phase_two(self) -> None:
        job = self.mgr.create_smt_job(duration_seconds=30.0, name="solo-cancel")
        self.mgr._schedule_pending()
        for _ in range(300):
            if job.state == "running":
                break
            await asyncio.sleep(0.01)
        self.assertEqual(job.state, "running")
        _j, accepted = self.mgr.request_cancel(job.id)
        self.assertTrue(accepted)
        await self._gather_runners()

        self.assertEqual(job.state, "cancelled")
        events = [e["event"] for e in job.events]
        self.assertIn("cancel_during_run", events)
        self.assertNotIn("smt_phase_switch", events)
        self.assertNotIn("smt_parallel_phase_start", events)
        self.assertIsNone(job.smt.comparison)
        self.assertEqual(self.mgr.allocator.free_core_count(0), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
