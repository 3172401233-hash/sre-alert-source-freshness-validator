from __future__ import annotations

import time
import tracemalloc
import unittest

from alertvalidator.config import EngineConfig
from alertvalidator.engine import ValidationEngine
from alertvalidator.model import Sample


class BoundednessTests(unittest.TestCase):
    def test_sustained_high_cardinality_is_bounded(self) -> None:
        config = EngineConfig(
            freshness_deadline=1.0,
            idle_entity_ttl=2.0,
            max_lanes_per_entity=2,
        )
        engine = ValidationEngine(config, clock=time.monotonic)
        tracemalloc.start()
        try:
            base = None
            final = None
            start = time.monotonic()
            seq = 0
            # Roughly 20k ingest events over a short sustained window.
            while time.monotonic() - start < 3.0:
                now = time.monotonic()
                for index in range(500):
                    entity = f"ent-{(index + seq) % 800}"
                    engine.ingest(
                        Sample(
                            entity=entity,
                            origin="r-a",
                            epoch=1,
                            seq=seq,
                            ts=now,
                            traffic=100.0,
                            error_rate=0.0,
                        )
                    )
                engine.sweep(now)
                if base is None and seq == 1:
                    base = tracemalloc.take_snapshot()
                seq += 1
            # Age everything out and confirm eviction drains live state.
            time.sleep(config.idle_entity_ttl + config.freshness_deadline + 0.5)
            engine.sweep(time.monotonic())
            final = tracemalloc.take_snapshot()
            self.assertLessEqual(engine.entity_count, 4)
            self.assertLessEqual(engine.lane_count, 8)
            self.assertGreater(engine.ingest_accepted, 10_000)
            self.assertIsNotNone(base)
            growth = sum(
                stat.size_diff for stat in final.compare_to(base, "lineno")
            )
        finally:
            tracemalloc.stop()

        # Allowed small allocator noise, but no unbounded multi-MB growth.
        self.assertLess(growth, 2 * 1024 * 1024, growth)


if __name__ == "__main__":
    unittest.main()
