"""Deterministic in-process chaos simulator.

The simulator models virtual time tick by tick and feeds the real
:class:`ValidationEngine`, so acceptance scenarios cover collector shutdown,
network splits, cross-region failover, out-of-order delivery and old-sample
replay without flaky sleeps.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .config import EngineConfig
from .engine import ValidationEngine
from .model import Sample, Status


@dataclass
class TruthState:
    # What the service is actually doing.
    fault: bool = False
    idle: bool = False
    # Whether each origin's collector is emitting and whether those datagrams
    # reach the worker.
    emitting: dict[str, bool] = field(default_factory=dict)
    partitioned: dict[str, bool] = field(default_factory=dict)


class DeterministicSimulator:
    def __init__(
        self,
        origins: list[str],
        entities: list[str],
        config: EngineConfig | None = None,
        tick: float = 1.0,
    ) -> None:
        self.tick = tick
        self.origins = list(origins)
        self.entities = list(entities)
        self.now = 0.0
        self.engine = ValidationEngine(
            config or EngineConfig(), clock=lambda: self.now
        )
        self.truth = {
            entity: TruthState(
                emitting={origin: True for origin in origins},
                partitioned={origin: False for origin in origins},
            )
            for entity in entities
        }
        self._seq: dict[str, int] = {origin: 0 for origin in origins}
        self._epoch: dict[str, int] = {origin: 1 for origin in origins}
        # Optional reorder buffer: origin -> held samples.
        self.reorder_depth = 0
        self._held: dict[str, list[Sample]] = {origin: [] for origin in origins}
        self.pending_replay: list[Sample] = []
        self.timeline: list[tuple[float, str, str, object]] = []
        self.events: list[object] = []

    def set_fault(self, fault: bool, entities: list[str] | None = None) -> None:
        for entity in entities or self.entities:
            self.truth[entity].fault = fault

    def set_idle(self, idle: bool, entities: list[str] | None = None) -> None:
        for entity in entities or self.entities:
            self.truth[entity].idle = idle

    def stop_origin(self, origin: str, stopped: bool = True) -> None:
        for state in self.truth.values():
            state.emitting[origin] = not stopped

    def partition_origin(self, origin: str, partitioned: bool = True) -> None:
        for state in self.truth.values():
            state.partitioned[origin] = partitioned

    def restart_origin(self, origin: str) -> None:
        # A restarted collector starts a new epoch and a fresh sequence.
        self._epoch[origin] += 1
        self._seq[origin] = 0
        for state in self.truth.values():
            state.emitting[origin] = True

    def queue_replay(self, sample: Sample) -> None:
        """Schedule an old datagram (e.g. copied during region switch)."""
        self.pending_replay.append(sample)

    def expected_status(self, entity: str) -> Status:
        """Ground-truth status under the current truth state."""
        state = self.truth[entity]
        fresh_origins = [
            origin
            for origin in self.origins
            if state.emitting[origin] and not state.partitioned[origin]
        ]
        if not fresh_origins:
            return Status.STALE
        if state.fault:
            return Status.FAULT
        if state.idle:
            return Status.IDLE
        return Status.HEALTHY

    def advance(self, ticks: int = 1) -> list[object]:
        events: list[object] = []
        for _ in range(ticks):
            self.now += self.tick
            for origin in self.origins:
                self._emit_origin(origin)
            for sample in self.pending_replay:
                result = self.engine.ingest(sample)
                self.timeline.append(
                    (self.now, "replay", sample.entity, result.reason or "accepted")
                )
            self.pending_replay.clear()
            events.extend(self.engine.sweep(self.now))
        self.events.extend(events)
        return events

    def _emit_origin(self, origin: str) -> None:
        for entity in self.entities:
            truth = self.truth[entity]
            if not truth.emitting[origin] or truth.partitioned[origin]:
                continue
            sample = Sample(
                entity=entity,
                origin=origin,
                epoch=self._epoch[origin],
                seq=self._seq[origin],
                ts=self.now,
                traffic=0.0 if truth.idle else 100.0,
                error_rate=0.9 if truth.fault else 0.0,
            )
            self._seq[origin] += 1
            if self.reorder_depth and len(self._held[origin]) < self.reorder_depth:
                self._held[origin].append(sample)
                continue
            result = self.engine.ingest(sample)
            self.timeline.append(
                (self.now, "ingest", entity, result.reason or "accepted")
            )
            self._flush_held(origin)

    def _flush_held(self, origin: str) -> None:
        held = self._held[origin]
        if not held:
            return
        # Deliver oldest first; watermark still rejects any regression.
        for sample in held:
            result = self.engine.ingest(sample)
            self.timeline.append(
                (self.now, "ingest-held", sample.entity, result.reason or "accepted")
            )
        held.clear()

    def status_map(self) -> dict[str, Status]:
        return {entity: self.engine.status(entity) for entity in self.entities}
