"""Tunable engine configuration.

Defaults are sized so that a dead collector is discovered within ~5-6 s with
a 1 s sampling cadence, well inside the 15 s detection budget.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class EngineConfig:
    # A lane (entity + origin) is fresh only if a sample arrived within this
    # window. Stale lanes can never contribute healthy evidence.
    freshness_deadline: float = 5.0
    # Error rate at or above this value on any fresh lane means a real fault.
    fault_error_rate: float = 0.5
    # Engine re-evaluation period.
    sweep_interval: float = 0.5
    # Hard cap on distinct origins tracked for one entity.
    max_lanes_per_entity: int = 8
    # Hard cap on live entities.  The TTL sweep removes churned entities; this
    # cap is a final memory bound for an unbounded high-cardinality stream.
    max_entities: int = 4096
    # An entity whose every lane has been stale for this long is evicted,
    # keeping memory bounded under high-cardinality churn.
    idle_entity_ttl: float = 60.0
    # Number of closed episodes retained per entity (counters are cumulative).
    max_episodes_per_entity: int = 64
    # Global ring for closed episode records.  Cumulative fault time is kept
    # separately, so evicting old episode rows cannot change error budget.
    max_closed_episodes: int = 8192
    # Status page write throttle.
    status_page_interval: float = 1.0
