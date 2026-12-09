"""Single source of truth for entity status.

Design invariants (mapped to the acceptance requirements):

* A lane is "fresh" only when a sample was observed within the freshness
  deadline. Stale lanes never assert HEALTHY or FAULT.
* Fresh evidence wins over stale evidence regardless of sample timestamps,
  so replayed/old samples from a previous region cannot clobber new data:
  they are rejected by the per-lane sequence watermark before touching
  state.
* With no fresh lane the entity is STALE (collection invalid), which is a
  distinct state from IDLE (fresh zero-traffic evidence) and FAULT (fresh
  evidence of service failure).
* Every status page, alerting and error-budget number is derived from this
  one engine state, so they always share the same timeline.
"""

from __future__ import annotations

import time
from collections import OrderedDict
from typing import Callable

from .config import EngineConfig
from .episodes import EpisodeTracker
from .model import (
    EntityState,
    IngestResult,
    Lane,
    Sample,
    Status,
    StatusEvent,
)


class ValidationEngine:
    def __init__(
        self,
        config: EngineConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config or EngineConfig()
        self._clock = clock
        self._entities: OrderedDict[str, EntityState] = OrderedDict()
        self.tracker = EpisodeTracker(
            self.config.max_episodes_per_entity,
            self.config.max_closed_episodes,
            self.config.max_entities,
        )
        # Cumulative counters survive bounded eviction.
        self.ingest_accepted = 0
        self.ingest_rejected = 0
        self.entity_evictions = 0
        self.reject_reasons: dict[str, int] = {}
        self._now = clock()

    @property
    def now(self) -> float:
        return self._now

    @property
    def entity_count(self) -> int:
        return len(self._entities)

    @property
    def lane_count(self) -> int:
        return sum(len(state.lanes) for state in self._entities.values())

    def ingest(self, sample: Sample) -> IngestResult:
        """Apply one sample, rejecting duplicate/reordered/replayed ones.

        Freshness is computed from *arrival* time (the engine clock), not the
        collector-reported timestamp, because a stopped collector's clock is
        exactly the untrusted evidence we must defend against.
        """
        state = self._entities.get(sample.entity)
        if state is None:
            if len(self._entities) >= self.config.max_entities:
                oldest_entity, _oldest_state = self._entities.popitem(last=False)
                self.tracker.close(oldest_entity, self._clock())
                self.entity_evictions += 1
            state = EntityState(sample.entity)
            self._entities[sample.entity] = state
        else:
            self._entities.move_to_end(sample.entity)
        lane = state.lanes.get(sample.origin)
        if lane is not None:
            if sample.epoch < lane.epoch:
                return self._reject("stale_epoch")
            if sample.epoch == lane.epoch and sample.seq <= lane.last_seq:
                return self._reject("replayed_or_reordered")
        if (
            lane is None
            and len(state.lanes) >= self.config.max_lanes_per_entity
        ):
            return self._reject("lane_capacity")
        accepted_epoch = sample.epoch if lane is None else max(lane.epoch, sample.epoch)
        observed_at = self._clock()
        state.lanes[sample.origin] = Lane(
            origin=sample.origin,
            epoch=accepted_epoch,
            last_seq=sample.seq,
            last_ts=sample.ts,
            last_observed=observed_at,
            traffic=sample.traffic,
            error_rate=sample.error_rate,
        )
        self._now = observed_at
        self.ingest_accepted += 1
        return IngestResult(True)

    def _reject(self, reason: str) -> IngestResult:
        self.ingest_rejected += 1
        self.reject_reasons[reason] = self.reject_reasons.get(reason, 0) + 1
        return IngestResult(False, reason)

    def sweep(self, now: float | None = None) -> list[StatusEvent]:
        """Re-evaluate every entity at the given/current time."""
        self._now = self._clock() if now is None else now
        events: list[StatusEvent] = []
        for entity in list(self._entities):
            state = self._entities[entity]
            status, fresh, stale = self._classify(state)
            if status is None:
                # All lanes idle far past the deadline: bound memory.
                self.tracker.close(entity, self._now)
                del self._entities[entity]
                continue
            if status != state.status:
                state.status = status
                state.status_since = self._now
                events.extend(
                    self.tracker.transition(
                        entity,
                        status,
                        self._now,
                        tuple(sorted(lane.origin for lane in fresh)),
                        tuple(sorted(lane.origin for lane in stale)),
                    )
                )
            elif not state.status_since:
                state.status_since = self._now
        return events

    def _classify(
        self, state: EntityState
    ) -> tuple[Status | None, list[Lane], list[Lane]]:
        fresh: list[Lane] = []
        stale: list[Lane] = []
        for lane in state.lanes.values():
            if lane.is_fresh(self._now, self.config.freshness_deadline):
                fresh.append(lane)
            else:
                stale.append(lane)
        if not fresh:
            if stale and all(
                self._now - lane.last_observed > self.config.idle_entity_ttl
                for lane in stale
            ):
                return None, fresh, stale
            return Status.STALE, fresh, stale
        # Any fresh lane reporting a real failure means a real fault.
        if any(
            lane.error_rate >= self.config.fault_error_rate
            and lane.traffic > 0.0
            for lane in fresh
        ):
            return Status.FAULT, fresh, stale
        # Fresh evidence of traffic with low error rate proves health.
        if any(lane.traffic > 0.0 for lane in fresh):
            return Status.HEALTHY, fresh, stale
        # Every fresh lane is a zero-traffic heartbeat.
        return Status.IDLE, fresh, stale

    def status(self, entity: str) -> Status | None:
        state = self._entities.get(entity)
        return None if state is None else state.status

    def snapshot(self) -> dict[str, dict[str, object]]:
        """Status page payload. Also consumed by alerting and budget."""
        page: dict[str, dict[str, object]] = {}
        for entity, state in self._entities.items():
            fresh_origins = sorted(
                lane.origin
                for lane in state.lanes.values()
                if lane.is_fresh(self._now, self.config.freshness_deadline)
            )
            page[entity] = {
                "status": state.status.value,
                "since": state.status_since,
                "fresh_origins": fresh_origins,
                "lane_count": len(state.lanes),
                "updated_at": self._now,
            }
        return page

    def open_faults(self) -> set[str]:
        return {
            entity
            for entity, episode in self.tracker.open_episodes.items()
            if episode.kind is Status.FAULT
        }

    def stale_entities(self) -> set[str]:
        return {
            entity
            for entity, episode in self.tracker.open_episodes.items()
            if episode.kind is Status.STALE
        }

    def error_budget_burn(self, now: float | None = None) -> dict[str, float]:
        """Fault duration per entity from the shared episode timeline."""
        point = self._now if now is None else now
        burn: dict[str, float] = {
            entity: duration
            for entity, duration in self.tracker.fault_totals.items()
            if duration > 0.0
        }
        open_episodes = self.tracker.open_episodes
        for entity, episode in open_episodes.items():
            if episode.kind is Status.FAULT:
                burn[entity] = burn.get(entity, 0.0) + max(0.0, point - episode.start)
        return burn
