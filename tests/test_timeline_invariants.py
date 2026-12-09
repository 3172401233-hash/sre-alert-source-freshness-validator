from __future__ import annotations

import json
import unittest

from alertvalidator.acceptance.scoring import passes_slo
from alertvalidator.acceptance.sim_scenarios import ALL_SCENARIOS
from alertvalidator.config import EngineConfig
from alertvalidator.engine import ValidationEngine
from alertvalidator.model import Sample, Status
from alertvalidator.transport import decode, encode


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def sample(entity: str = "svc", seq: int = 0, *, error_rate: float = 0.0) -> Sample:
    return Sample(
        entity=entity,
        origin="r-a",
        epoch=1,
        seq=seq,
        ts=0.0,
        traffic=100.0,
        error_rate=error_rate,
    )


class TimelineInvariantTests(unittest.TestCase):
    def test_one_event_per_transition(self) -> None:
        clock = FakeClock()
        engine = ValidationEngine(
            EngineConfig(freshness_deadline=100.0), clock=clock
        )

        events = engine.sweep(0.0)
        self.assertEqual(events, [])

        engine.ingest(sample(seq=0))
        events = engine.sweep(0.0)
        self.assertEqual(len(events), 1)
        self.assertIsNone(events[0].old)
        self.assertIs(events[0].new, Status.HEALTHY)

        clock.t = 1.0
        engine.ingest(sample(seq=1, error_rate=0.9))
        events = engine.sweep(1.0)
        self.assertEqual(len(events), 1)
        self.assertIs(events[0].old, Status.HEALTHY)
        self.assertIs(events[0].new, Status.FAULT)
        self.assertEqual(len(engine.tracker.open_episodes), 1)
        self.assertEqual(len(engine.tracker.all_closed()), 1)

    def test_error_budget_uses_cumulative_closed_fault_time(self) -> None:
        clock = FakeClock()
        engine = ValidationEngine(
            EngineConfig(freshness_deadline=100.0), clock=clock
        )
        engine.ingest(sample(seq=0))
        engine.sweep(0.0)

        clock.t = 1.0
        engine.ingest(sample(seq=1, error_rate=0.9))
        engine.sweep(1.0)

        clock.t = 10.0
        engine.ingest(sample(seq=2))
        engine.sweep(10.0)

        self.assertAlmostEqual(engine.error_budget_burn(10.0)["svc"], 9.0)

    def test_closed_episode_ring_is_bounded_but_budget_is_cumulative(self) -> None:
        clock = FakeClock()
        engine = ValidationEngine(
            EngineConfig(
                freshness_deadline=100.0,
                max_closed_episodes=3,
            ),
            clock=clock,
        )
        engine.ingest(sample(seq=0))
        engine.sweep(0.0)

        for seq in range(1, 7):
            clock.t = float(seq)
            engine.ingest(sample(seq=seq, error_rate=0.9 if seq % 2 else 0.0))
            engine.sweep(float(seq))

        self.assertLessEqual(engine.tracker.closed_count, 3)
        self.assertAlmostEqual(engine.tracker.fault_seconds("svc"), 3.0)

    def test_entity_count_has_hard_lru_bound(self) -> None:
        clock = FakeClock()
        engine = ValidationEngine(
            EngineConfig(max_entities=2), clock=clock
        )
        for index in range(3):
            engine.ingest(sample(entity=f"ent-{index}", seq=0))

        engine.sweep(0.0)
        self.assertEqual(engine.entity_count, 2)
        self.assertEqual(engine.entity_evictions, 1)
        self.assertIsNone(engine.status("ent-0"))
        self.assertIsNotNone(engine.status("ent-2"))

    def test_decode_rejects_out_of_range_and_watermark_values(self) -> None:
        encoded = encode(sample())
        payload = json.loads(encoded)

        payload["er"] = 1.5
        self.assertIsNone(decode(json.dumps(payload).encode()))

        payload = json.loads(encoded)
        payload["tr"] = -1.0
        self.assertIsNone(decode(json.dumps(payload).encode()))

        payload = json.loads(encoded)
        payload["s"] = -1
        self.assertIsNone(decode(json.dumps(payload).encode()))

        payload = json.loads(encoded)
        payload["e"] = ""
        self.assertIsNone(decode(json.dumps(payload).encode()))


class DeterministicAcceptanceTests(unittest.TestCase):
    def test_all_simulated_scenarios_meet_slo(self) -> None:
        for scenario in ALL_SCENARIOS:
            report = scenario().evaluate()
            ok, failures = passes_slo(report)
            self.assertTrue(
                ok,
                f"{report['name']} failed: {failures}; report={report}",
            )
            self.assertEqual(report["stale_as_healthy"], 0, report)
            self.assertEqual(report["missed_faults"], 0, report)


if __name__ == "__main__":
    unittest.main()
