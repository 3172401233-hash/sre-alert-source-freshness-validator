"""Episode tracking and alert derivation.

An episode is a maximal contiguous interval during which an entity stays in
one status.  Only FAULT episodes consume the error budget; STALE episodes are
collection failures; IDLE is informational.

The tracker emits exactly one :class:`StatusEvent` for each status transition,
including the first observed status.  Closing one episode and opening its
successor is bookkeeping, not a second alert.

Closed episode records live in a bounded global ring.  Cumulative FAULT
duration is stored separately, so error-budget totals survive ring eviction.
"""

from __future__ import annotations

from collections import OrderedDict, deque

from .model import Episode, Status, StatusEvent


class EpisodeTracker:
    def __init__(
        self,
        max_per_entity: int = 64,
        max_closed_total: int = 8192,
        max_budget_entities: int = 4096,
    ) -> None:
        self._open: dict[str, Episode] = {}
        self._closed: deque[Episode] = deque(maxlen=max_closed_total)
        self._fault_seconds: OrderedDict[str, float] = OrderedDict()
        self._max_budget_entities = max_budget_entities
        # Retained for compatibility with callers that size per-entity history.
        self.max_per_entity = max_per_entity
        self.max_closed_total = max_closed_total
        self.counters: dict[Status, int] = {status: 0 for status in Status}

    @property
    def open_episodes(self) -> dict[str, Episode]:
        return dict(self._open)

    @property
    def closed_count(self) -> int:
        return len(self._closed)

    def closed_episodes(self, entity: str) -> list[Episode]:
        return [episode for episode in self._closed if episode.entity == entity]

    def fault_seconds(self, entity: str) -> float:
        return self._fault_seconds.get(entity, 0.0)

    @property
    def fault_totals(self) -> dict[str, float]:
        return dict(self._fault_seconds)

    def transition(
        self,
        entity: str,
        new_status: Status,
        now: float,
        fresh_origins: tuple[str, ...],
        stale_origins: tuple[str, ...],
    ) -> list[StatusEvent]:
        current = self._open.get(entity)
        if current is not None and current.kind == new_status:
            return []

        old_status: Status | None = None
        if current is not None:
            old_status = current.kind
            self._store_closed(
                Episode(current.entity, current.kind, current.start, now)
            )
            del self._open[entity]

        self._open[entity] = Episode(entity, new_status, now, now)
        self.counters[new_status] += 1
        return [
            StatusEvent(
                entity,
                old_status,
                new_status,
                now,
                fresh_origins,
                stale_origins,
            )
        ]

    def close(self, entity: str, now: float) -> Episode | None:
        current = self._open.pop(entity, None)
        if current is None:
            return None
        return self._store_closed(
            Episode(current.entity, current.kind, current.start, now)
        )

    def _store_closed(self, episode: Episode) -> Episode:
        self._closed.append(episode)
        if episode.kind is Status.FAULT:
            total = self._fault_seconds.get(episode.entity, 0.0) + episode.duration
            self._fault_seconds[episode.entity] = total
            self._fault_seconds.move_to_end(episode.entity)
            while len(self._fault_seconds) > self._max_budget_entities:
                self._fault_seconds.popitem(last=False)
        return episode

    def all_closed(self) -> list[Episode]:
        return list(self._closed)
