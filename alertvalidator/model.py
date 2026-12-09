"""Core data model."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Status(str, Enum):
    # Live evidence proves the service is serving traffic without errors.
    HEALTHY = "healthy"
    # Live evidence proves the service is up but receives no traffic.
    IDLE = "idle"
    # Live evidence proves a real service-level failure.
    FAULT = "fault"
    # No fresh evidence exists. Collection is invalid/unknown and this state
    # is explicitly never treated as healthy.
    STALE = "stale"


@dataclass(frozen=True)
class Sample:
    entity: str
    origin: str
    # Generation id of the emitting collector. A restarted collector gets a
    # new epoch; replayed datagrams from an old epoch are detectable.
    epoch: int
    # Monotonic per-origin sequence number. The per-lane watermark rejects
    # duplicated, reordered or replayed samples.
    seq: int
    # Collector-side timestamp (diagnostics only; freshness uses arrival).
    ts: float
    # Observed traffic volume; zero means no traffic (heartbeat only).
    traffic: float
    # Fraction of failed requests in [0, 1].
    error_rate: float


@dataclass
class Lane:
    """Last accepted sample for one (entity, origin)."""

    origin: str
    epoch: int = 0
    last_seq: int = -1
    last_ts: float = 0.0
    last_observed: float = 0.0
    traffic: float = 0.0
    error_rate: float = 0.0

    def is_fresh(self, now: float, deadline_window: float) -> bool:
        return now - self.last_observed <= deadline_window


@dataclass
class EntityState:
    entity: str
    lanes: dict[str, Lane] = field(default_factory=dict)
    status: Status = Status.STALE
    status_since: float = 0.0


@dataclass(frozen=True)
class IngestResult:
    accepted: bool
    reason: str = ""


@dataclass(frozen=True)
class Episode:
    entity: str
    kind: Status
    start: float
    end: float

    @property
    def duration(self) -> float:
        return max(0.0, self.end - self.start)


@dataclass(frozen=True)
class StatusEvent:
    entity: str
    old: Status | None
    new: Status
    at: float
    fresh_origins: tuple[str, ...]
    stale_origins: tuple[str, ...]
