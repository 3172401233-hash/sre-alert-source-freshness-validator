from __future__ import annotations

import unittest

from alertvalidator.acceptance.scoring import (
    SLO_LIMITS,
    Observation,
    ScenarioResult,
    passes_slo,
)
from alertvalidator.model import Episode, Status


class ScoringTests(unittest.TestCase):
    def test_stale_evidence_counted_as_unhealthy(self) -> None:
        result = ScenarioResult("x", "test")
        result.record(1.0, "e", Status.HEALTHY, Status.STALE)
        self.assertEqual(result.stale_as_healthy, 1)
        report = result.evaluate()
        ok, failures = passes_slo(report)
        self.assertFalse(ok)
        self.assertTrue(any("stale_as_healthy" in item for item in failures))

    def test_wrong_episode_detected(self) -> None:
        result = ScenarioResult("x", "test")
        # Truth says FAULT for the whole interval; an observed HEALTHY
        # episode inside it is a genuine error episode.
        for at in range(10):
            result.observations.append(
                Observation(float(at), "e", Status.FAULT, Status.FAULT)
            )
        result.episodes = [
            Episode("e", Status.HEALTHY, 2.0, 5.0),
            Episode("e", Status.FAULT, 0.0, 9.0),
        ]
        self.assertEqual(result.wrong_episode_ratio(), 0.5)

    def test_detection_budget_enforced(self) -> None:
        result = ScenarioResult("x", "test")
        result.fault_starts["e"] = 0.0
        result.fault_detections["e"] = SLO_LIMITS[
            "max_fault_detection_seconds"
        ] + 1.0
        ok, failures = passes_slo(result.evaluate())
        self.assertFalse(ok)
        self.assertTrue(any("detection" in item for item in failures))

    def test_missed_fault_accounting(self) -> None:
        result = ScenarioResult("x", "test")
        result.mark_fault_start("e", 0.0)
        result.mark_fault_end("e", 5.0)
        self.assertEqual(result.missed_faults, 1)
        result.mark_fault_start("f", 0.0)
        result.mark_detection("f", 2.0)
        result.mark_fault_end("f", 5.0)
        self.assertEqual(result.missed_faults, 1)


if __name__ == "__main__":
    unittest.main()
