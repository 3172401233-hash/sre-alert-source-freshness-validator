"""Ground-truth comparison and SLO scoring shared by every scenario."""

from __future__ import annotations

from dataclasses import dataclass, field

from alertvalidator.model import Episode, Status


@dataclass
class Observation:
    at: float
    entity: str
    observed: Status
    expected: Status


@dataclass
class ScenarioResult:
    name: str
    mode: str
    observations: list[Observation] = field(default_factory=list)
    # First time an observed FAULT followed a ground-truth fault start.
    fault_detections: dict[str, float] = field(default_factory=dict)
    fault_starts: dict[str, float] = field(default_factory=dict)
    # First time an observed STALE followed a ground-truth collection loss.
    stale_detections: dict[str, float] = field(default_factory=dict)
    stale_starts: dict[str, float] = field(default_factory=dict)
    # First time observed status matched the new region's truth after switch.
    failover_convergences: dict[str, float] = field(default_factory=dict)
    failover_starts: dict[str, float] = field(default_factory=dict)
    stale_as_healthy = 0
    missed_faults = 0
    peak_entities: int = 0
    peak_lanes: int = 0
    peak_rss_kb: int = 0
    episodes: list[Episode] = field(default_factory=list)

    def record(self, at: float, entity: str, observed: Status, expected: Status) -> None:
        self.observations.append(Observation(at, entity, observed, expected))
        # Hard invariant: expired evidence must never look healthy.
        if expected is Status.STALE and observed is Status.HEALTHY:
            self.stale_as_healthy += 1
        if expected is Status.FAULT and observed is not Status.FAULT:
            if entity not in self.fault_detections:
                # Counted at fault end if never detected.
                pass

    def mark_fault_start(self, entity: str, at: float) -> None:
        if entity not in self.fault_starts:
            self.fault_starts[entity] = at

    def mark_fault_end(self, entity: str, at: float) -> None:
        start = self.fault_starts.pop(entity, None)
        if start is not None and entity not in self.fault_detections:
            self.missed_faults += 1

    def mark_detection(self, entity: str, at: float) -> None:
        if entity in self.fault_starts and entity not in self.fault_detections:
            self.fault_detections[entity] = at - self.fault_starts[entity]

    def mark_stale_start(self, entity: str, at: float) -> None:
        if entity not in self.stale_starts:
            self.stale_starts[entity] = at

    def mark_stale_detected(self, entity: str, at: float) -> None:
        if entity in self.stale_starts and entity not in self.stale_detections:
            self.stale_detections[entity] = at - self.stale_starts[entity]

    def mark_failover_start(self, entity: str, at: float) -> None:
        self.failover_starts.setdefault(entity, at)

    def mark_failover_converged(self, entity: str, at: float) -> None:
        if entity in self.failover_starts and entity not in self.failover_convergences:
            self.failover_convergences[entity] = at - self.failover_starts[entity]

    @property
    def wrong_observations(self) -> int:
        return sum(
            1
            for item in self.observations
            if item.observed != item.expected
        )

    @property
    def mismatch_ratio(self) -> float:
        if not self.observations:
            return 0.0
        return self.wrong_observations / len(self.observations)

    def wrong_episode_ratio(self, grace: float = 0.0) -> float:
        """Fraction of observed episodes whose interval contradicts truth.

        Transitions inside the SLO detection grace window are not episodes,
        they are detection latency; intervals beyond grace are scored here.
        """
        if not self.episodes:
            return 0.0
        wrong = 0
        for episode in self.episodes:
            expected = self._expected_during(episode.entity, episode.start + grace, episode.end)
            if expected is not None and episode.kind not in expected:
                wrong += 1
        return wrong / len(self.episodes)

    def _expected_during(
        self, entity: str, start: float, end: float
    ) -> set[Status] | None:
        states = {
            item.expected
            for item in self.observations
            if item.entity == entity and start <= item.at <= end
        }
        return states or None

    def evaluate(self) -> dict[str, object]:
        detection_max = max(self.fault_detections.values(), default=0.0)
        stale_detection_max = max(self.stale_detections.values(), default=0.0)
        convergence_max = max(self.failover_convergences.values(), default=0.0)
        return {
            "name": self.name,
            "mode": self.mode,
            "observations": len(self.observations),
            "mismatch_ratio": round(self.mismatch_ratio, 6),
            "wrong_episode_ratio": round(self.wrong_episode_ratio(), 6),
            "stale_as_healthy": self.stale_as_healthy,
            "missed_faults": self.missed_faults,
            "max_fault_detection_seconds": round(detection_max, 3),
            "max_stale_detection_seconds": round(stale_detection_max, 3),
            "max_failover_convergence_seconds": round(convergence_max, 3),
            "peak_entities": self.peak_entities,
            "peak_lanes": self.peak_lanes,
            "peak_rss_kb": self.peak_rss_kb,
            "episodes": len(self.episodes),
        }


SLO_LIMITS = {
    "stale_as_healthy": 0,
    "missed_faults": 0,
    "wrong_episode_ratio": 0.005,
    "max_fault_detection_seconds": 15.0,
    "max_stale_detection_seconds": 15.0,
    "max_failover_convergence_seconds": 30.0,
}


def passes_slo(report: dict[str, object]) -> tuple[bool, list[str]]:
    failures: list[str] = []
    for key, limit in SLO_LIMITS.items():
        value = report.get(key, 0)
        if isinstance(value, (int, float)) and value > limit:
            failures.append(f"{key}={value} > {limit}")
    return not failures, failures
