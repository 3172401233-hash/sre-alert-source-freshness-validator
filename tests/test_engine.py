from __future__ import annotations

import unittest

from alertvalidator.config import EngineConfig
from alertvalidator.engine import ValidationEngine
from alertvalidator.model import Sample, Status


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def make_sample(origin="r-a", seq=0, *, epoch=1, traffic=100.0, error_rate=0.0):
    return Sample(
        entity="svc",
        origin=origin,
        epoch=epoch,
        seq=seq,
        ts=0.0,
        traffic=traffic,
        error_rate=error_rate,
    )


class EngineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.engine = ValidationEngine(
            EngineConfig(freshness_deadline=5.0, idle_entity_ttl=20.0),
            clock=self.clock,
        )

    def test_stale_evidence_never_healthy(self) -> None:
        self.engine.ingest(make_sample(seq=0))
        self.engine.sweep(1.0)
        self.assertIs(self.engine.status("svc"), Status.HEALTHY)
        self.clock.t = 6.0
        self.engine.sweep()
        self.assertIs(self.engine.status("svc"), Status.STALE)
        self.assertEqual(self.engine.snapshot()["svc"]["status"], "stale")

    def test_out_of_order_and_duplicates_rejected(self) -> None:
        self.engine.ingest(make_sample(seq=1))
        duplicate = self.engine.ingest(make_sample(seq=1))
        old = self.engine.ingest(make_sample(seq=0))
        self.assertFalse(duplicate.accepted)
        self.assertFalse(old.accepted)
        self.assertEqual(self.engine.ingest_rejected, 2)

    def test_old_epoch_replay_rejected(self) -> None:
        self.engine.ingest(make_sample(seq=0, epoch=2))
        replayed = self.engine.ingest(make_sample(seq=99, epoch=1))
        self.assertFalse(replayed.accepted)
        self.assertEqual(replayed.reason, "stale_epoch")

    def test_idle_distinct_from_stale_and_fault(self) -> None:
        self.engine.ingest(make_sample(seq=0, traffic=0.0))
        self.engine.sweep(1.0)
        self.assertIs(self.engine.status("svc"), Status.IDLE)
        self.clock.t = 2.0
        self.engine.ingest(make_sample(seq=1, traffic=0.0))
        self.engine.sweep()
        self.assertIs(self.engine.status("svc"), Status.IDLE)

    def test_fresh_fault_detected_and_episode_opened(self) -> None:
        self.engine.ingest(make_sample(seq=0))
        self.engine.sweep(1.0)
        self.engine.ingest(make_sample(seq=1, error_rate=0.9))
        events = self.engine.sweep(2.0)
        self.assertIs(self.engine.status("svc"), Status.FAULT)
        self.assertTrue(any(event.new is Status.FAULT for event in events))
        self.assertEqual(self.engine.error_budget_burn(10.0)["svc"], 8.0)

    def test_multi_source_majority_health_during_one_stale_lane(self) -> None:
        for origin in ("r-a", "r-b"):
            self.engine.ingest(make_sample(origin, seq=0))
        self.engine.sweep(1.0)
        self.clock.t = 5.5
        self.engine.ingest(make_sample(origin="r-b", seq=1))
        self.engine.sweep()
        self.assertIs(self.engine.status("svc"), Status.HEALTHY)

    def test_memory_bounded_after_idle_eviction(self) -> None:
        for index in range(50):
            sample = make_sample(seq=index)
            object.__setattr__(sample, "entity", f"ent-{index}")
            self.engine.ingest(sample)
        self.engine.sweep(1.0)
        self.assertEqual(self.engine.entity_count, 50)
        self.clock.t = 30.0
        self.engine.sweep()
        self.assertEqual(self.engine.entity_count, 0)

    def test_lane_capacity_is_bounded(self) -> None:
        engine = ValidationEngine(
            EngineConfig(max_lanes_per_entity=2), clock=self.clock
        )
        engine.ingest(make_sample("r-a", seq=0))
        engine.ingest(make_sample("r-b", seq=0))
        third = engine.ingest(make_sample("r-c", seq=0))
        self.assertFalse(third.accepted)
        self.assertEqual(third.reason, "lane_capacity")


if __name__ == "__main__":
    unittest.main()
