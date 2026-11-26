"""Tests for the replication simulator.

Run: python3 -m unittest -v test_replica_sim.py
"""

import unittest

from replica_sim import ReplicationSimulator, SimError, parse_marker


def drain(sim):
    return [d for d in sim.decisions]


class MarkerTest(unittest.TestCase):
    def test_marker_roundtrip(self):
        self.assertEqual(parse_marker("e3@42"), (3, 42))
        with self.assertRaises(ValueError):
            parse_marker("e3/42")
        with self.assertRaises(ValueError):
            parse_marker("12")

    def test_every_write_returns_marker_with_term(self):
        sim = ReplicationSimulator()
        for _ in range(5):
            info = sim.write()
            self.assertEqual(parse_marker(info["marker"])[0], sim.epoch)
        self.assertEqual(parse_marker(sim.last_writes[0]["marker"]), (1, 5))


class ReadYourWritesTest(unittest.TestCase):
    def test_fresh_replica_serves_immediately(self):
        sim = ReplicationSimulator()
        info = sim.write()
        sim.tick(500)  # let replicas catch up
        rec = sim.read(info["marker"])
        self.assertEqual(rec["outcome"], "served")
        self.assertEqual(rec["reason"], "REPLICA_FRESH")
        self.assertEqual(rec["node"], "r1")  # lower latency wins the tie
        self.assertEqual(rec["waited_ms"], 0.0)

    def test_paused_replicas_fall_back_inside_quota(self):
        sim = ReplicationSimulator()
        info = sim.write()
        sim.set_fault("r1", "pause")
        sim.set_fault("r2", "pause")
        rec = sim.read(info["marker"])
        self.assertEqual(rec["outcome"], "fallback", "quota has room from the cold-start window")
        self.assertEqual(rec["reason"], "PRIMARY_FALLBACK")
        self.assertGreaterEqual(rec["waited_ms"], 240.0)
        self.assertEqual(rec["node"], "p")

    def test_wait_is_bounded_by_budget(self):
        sim = ReplicationSimulator()
        info = sim.write()
        sim.set_fault("r1", "pause")
        sim.set_fault("r2", "pause")
        rec = sim.read(info["marker"], wait_budget_ms=40.0)
        self.assertLessEqual(rec["waited_ms"], 41.0)
        self.assertEqual(rec["outcome"], "fallback")

    def test_no_marker_read_never_waits(self):
        sim = ReplicationSimulator()
        sim.write()
        rec = sim.read(None)
        self.assertEqual(rec["reason"], "REPLICA_NO_MARKER")
        self.assertEqual(rec["waited_ms"], 0.0)
        self.assertEqual(rec["outcome"], "served")


class StaleTermTest(unittest.TestCase):
    def test_old_term_marker_is_never_served_by_new_primary(self):
        sim = ReplicationSimulator()
        for _ in range(30):
            sim.write()
        sim._advance(20.0)
        old_marker = sim.last_writes[0]["marker"]
        sim.set_fault("r1", "pause")
        sim.failover()
        # new primary's LSN restarts at 0; after plenty of writes an old-term
        # e1@5 is numerically below the new term's position. Must still fail.
        for _ in range(12):
            sim.write()
        rec = sim.read(old_marker)
        self.assertEqual(rec["reason"], "STALE_EPOCH")
        self.assertEqual(rec["outcome"], "rejected")
        self.assertIn("term", rec["detail"])

    def test_future_term_marker_rejected(self):
        sim = ReplicationSimulator()
        rec = sim.read("e9@1")
        self.assertEqual(rec["reason"], "STALE_EPOCH")

    def test_promoted_replica_epoch_is_new(self):
        sim = ReplicationSimulator()
        for _ in range(10):
            sim.write()
        sim._advance(200)
        res = sim.failover()
        self.assertEqual(res["epoch"], 2)
        self.assertEqual(res["primary"], "r1")
        self.assertEqual(res["old_primary"], "p")
        # other replica restarts application at 0 in the new term
        r2 = next(n for n in sim.nodes if n.id == "r2")
        self.assertEqual(r2.epoch, 2)
        self.assertEqual(r2.applied, 0.0)


class FailoverTest(unittest.TestCase):
    def test_new_term_reads_work_after_failover(self):
        sim = ReplicationSimulator()
        sim.failover()
        info = sim.write()
        sim.tick(1000)
        rec = sim.read(info["marker"])
        self.assertEqual(rec["outcome"], "served")
        self.assertEqual(rec["marker"], info["marker"])

    def test_failover_requires_a_replica(self):
        sim = ReplicationSimulator()
        sim.set_fault("r1", "down")
        sim.set_fault("r2", "down")
        with self.assertRaises(SimError):
            sim.failover()

    def test_retired_primary_can_rejoin(self):
        sim = ReplicationSimulator()
        sim.failover()
        sim.set_fault("p", "rejoin")
        p = next(n for n in sim.nodes if n.id == "p")
        self.assertEqual(p.role, "replica")
        self.assertEqual(p.applied, 0.0)
        sim.tick(1000)
        state = sim.state()
        p_state = next(n for n in state["nodes"] if n["id"] == "p")
        self.assertTrue(p_state["replicating"])
        self.assertEqual(p_state["epoch"], sim.epoch)


class BudgetTest(unittest.TestCase):
    def test_fallback_quota_does_not_grow_unbounded(self):
        sim = ReplicationSimulator()
        for _ in range(5):
            sim.write()
        for r in sim.replicas:
            sim.set_fault(r.id, "pause")
        info = sim.write()
        limit = sim._quota_limit()
        self.assertGreater(limit, 0, "cold start gets the full rolling allowance")
        results = [sim.read(info["marker"], wait_budget_ms=10) for _ in range(200)]
        fallbacks = sum(1 for r in results if r["fallback"])
        rejected = sum(1 for r in results if r["outcome"] == "rejected")
        # the quota is a rolling share, not a lifetime cap: in any window of
        # `fallback_window` decisions at most `limit` may hit the primary.
        window = sim.quota_window.maxlen
        flags = [1 if r["fallback"] else 0 for r in results]
        worst = max(sum(flags[i:i + window]) for i in range(len(flags) - window + 1))
        self.assertLessEqual(worst, limit)
        self.assertGreater(rejected, 0)
        self.assertGreater(fallbacks, 0)
        self.assertEqual(fallbacks + rejected, 200)
        self.assertAlmostEqual(fallbacks / 200, limit / window, delta=0.1)

    def test_primary_backpressure_stops_the_stampede(self):
        sim = ReplicationSimulator()
        sim.update_config({"fallback_limit_pct": 100, "primary_lanes": 1,
                           "primary_service_ms": 40, "primary_queue_wait_ms": 20})
        for _ in range(3):
            sim.write()
        for r in sim.replicas:
            sim.set_fault(r.id, "pause")
        info = sim.write()
        results = [sim.read(info["marker"], wait_budget_ms=0) for _ in range(10)]
        reasons = [r["reason"] for r in results]
        self.assertIn("PRIMARY_BACKPRESSURE", reasons)
        self.assertIn("PRIMARY_FALLBACK", reasons)

    def test_zero_quota_fails_explicitly(self):
        sim = ReplicationSimulator()
        sim.update_config({"fallback_limit_pct": 0})
        for _ in range(2):
            sim.write()
        for r in sim.replicas:
            sim.set_fault(r.id, "pause")
        info = sim.write()
        rec = sim.read(info["marker"], wait_budget_ms=10)
        self.assertEqual(rec["reason"], "WAIT_BUDGET_EXHAUSTED")
        self.assertFalse(rec["fallback"])

    def test_all_replicas_down(self):
        sim = ReplicationSimulator()
        sim.set_fault("r1", "down")
        sim.set_fault("r2", "down")
        rec = sim.read(None)
        self.assertIn(rec["outcome"], ("fallback", "rejected"))
        info = sim.write()
        rec = sim.read(info["marker"], wait_budget_ms=10)
        self.assertEqual(rec["outcome"], "fallback")


class ScenarioTest(unittest.TestCase):
    def test_failover_and_read_storm_together(self):
        sim = ReplicationSimulator()
        summary = sim.run_failover_storm(read_count=120, stale_pct=20, no_marker_pct=20)
        self.assertTrue(summary["ok"], summary["checks"])
        self.assertEqual(summary["epoch_after"], summary["epoch_before"] + 1)
        self.assertEqual(summary["stale_rejected"], 24)
        self.assertGreater(summary["budget_rejected"], 0)
        self.assertLess(summary["primary_fallback"], 60)
        self.assertGreater(summary["healed_reads"], 8)

    def test_scenario_is_deterministic(self):
        a = ReplicationSimulator().run_failover_storm()
        b = ReplicationSimulator().run_failover_storm()
        strip = lambda s: {k: v for k, v in s.items() if k not in ("finished_at_ms",)}
        self.assertEqual(strip(a), strip(b))


if __name__ == "__main__":
    unittest.main()
