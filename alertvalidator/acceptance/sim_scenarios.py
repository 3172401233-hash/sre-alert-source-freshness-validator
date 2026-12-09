"""Deterministic acceptance scenarios driven by virtual time."""

from __future__ import annotations

from alertvalidator.acceptance.scoring import ScenarioResult
from alertvalidator.config import EngineConfig
from alertvalidator.model import Sample, Status
from alertvalidator.simulator import TruthState
from alertvalidator.simulator import DeterministicSimulator


def _observe(sim: DeterministicSimulator, result: ScenarioResult) -> None:
    for entity in sim.entities:
        observed = sim.engine.status(entity) or Status.STALE
        expected = sim.expected_status(entity)
        result.record(sim.now, entity, observed, expected)
        if expected is Status.FAULT:
            result.mark_detection(entity, sim.now)


def scenario_dead_collector() -> ScenarioResult:
    """Collector stops reporting; stale evidence must never stay healthy."""
    sim = DeterministicSimulator(["r-a"], ["svc-checkout"])
    result = ScenarioResult("dead-collector", "simulator")
    sim.advance(3)
    _observe(sim, result)
    assert sim.engine.status("svc-checkout") is Status.HEALTHY
    sim.stop_origin("r-a")
    result.mark_stale_start("svc-checkout", sim.now)
    event_index = len(sim.events)
    sim.advance(20)
    for event in sim.events[event_index:]:
        if event.new is Status.STALE:
            result.mark_stale_detected("svc-checkout", event.at)
    _observe(sim, result)
    # It must have moved through STALE, never HEALTHY, after the deadline.
    assert sim.engine.status("svc-checkout") is Status.STALE
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_short_gap() -> ScenarioResult:
    """Brief blip inside the freshness window must not open a fault/stale."""
    sim = DeterministicSimulator(["r-a"], ["svc-gateway"])
    result = ScenarioResult("short-gap", "simulator")
    sim.advance(2)
    sim.partition_origin("r-a", True)
    sim.advance(2)  # shorter than the 5 s deadline
    sim.partition_origin("r-a", False)
    sim.advance(10)
    _observe(sim, result)
    statuses = {episode.kind for episode in sim.engine.tracker.all_closed()}
    assert Status.STALE not in statuses and Status.FAULT not in statuses
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_real_fault() -> ScenarioResult:
    """A genuine service fault must be detected with zero misses."""
    sim = DeterministicSimulator(["r-a", "r-b"], ["svc-payments"])
    result = ScenarioResult("real-fault", "simulator")
    sim.advance(2)
    sim.set_fault(True)
    for entity in sim.entities:
        result.mark_fault_start(entity, sim.now)
    event_index = len(sim.events)
    sim.advance(8)
    for event in sim.events[event_index:]:
        if event.new is Status.FAULT:
            result.mark_detection(event.entity, event.at)
    _observe(sim, result)
    assert sim.engine.status("svc-payments") is Status.FAULT
    sim.set_fault(False)
    for entity in sim.entities:
        result.mark_fault_end(entity, sim.now)
    sim.advance(5)
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_no_traffic() -> ScenarioResult:
    """Zero-traffic heartbeats read IDLE, never FAULT or STALE."""
    sim = DeterministicSimulator(["r-a"], ["svc-batch"])
    result = ScenarioResult("no-traffic", "simulator")
    sim.advance(2)
    sim.set_idle(True)
    sim.advance(10)
    _observe(sim, result)
    assert sim.engine.status("svc-batch") is Status.IDLE
    sim.set_idle(False)
    sim.advance(3)
    assert sim.engine.status("svc-batch") is Status.HEALTHY
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_failover_clobber() -> ScenarioResult:
    """Old-region samples replayed after switch must not overwrite new data."""
    sim = DeterministicSimulator(["r-old", "r-new"], ["svc-catalog"])
    result = ScenarioResult("failover-clobber", "simulator")
    # The new region is not serving before the switch.
    sim.stop_origin("r-new")
    sim.advance(3)
    old_lane = sim.engine._entities["svc-catalog"].lanes["r-old"]  # noqa: SLF001
    sim.stop_origin("r-old")
    sim.stop_origin("r-new", False)
    for entity in sim.entities:
        result.mark_failover_start(entity, sim.now)
    # The new region takes over; convergence means its lane is fresh evidence.
    for _ in range(10):
        sim.advance(1)
        page = sim.engine.snapshot()["svc-catalog"]
        if (
            sim.engine.status("svc-catalog") is Status.HEALTHY
            and "r-new" in page["fresh_origins"]
        ):
            for entity in sim.entities:
                result.mark_failover_converged(entity, sim.now)
            break
    else:
        raise AssertionError("new region did not converge")
    _observe(sim, result)
    # A copied old datagram arrives late with an obsolete sequence/epoch.
    replayed = Sample(
        entity="svc-catalog",
        origin="r-old",
        epoch=old_lane.epoch,
        seq=old_lane.last_seq,
        ts=old_lane.last_ts,
        traffic=old_lane.traffic,
        error_rate=old_lane.error_rate,
    )
    before = sim.engine.ingest_rejected
    sim.queue_replay(replayed)
    sim.advance(1)
    assert sim.engine.ingest_rejected == before + 1
    assert sim.engine.status("svc-catalog") is not Status.STALE
    page = sim.engine.snapshot()["svc-catalog"]
    assert "r-new" in page["fresh_origins"]
    sim.advance(5)
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_combined_chaos() -> ScenarioResult:
    """Multi-source fault + split + shutdown + failover at the same time."""
    origins = ["r-a", "r-b", "r-c"]
    entities = [f"svc-{name}" for name in ("auth", "cart", "search", "profile")]
    sim = DeterministicSimulator(origins, entities)
    result = ScenarioResult("combined-chaos", "simulator")
    sim.advance(3)
    # r-a partitions and its collector then dies; r-b sees a real fault;
    # r-c stays healthy. Cross-region switch promotes r-c coverage.
    sim.partition_origin("r-a", True)
    sim.stop_origin("r-a")
    sim.set_fault(True, ["svc-cart"])
    result.mark_fault_start("svc-cart", sim.now)
    event_index = len(sim.events)
    sim.advance(8)
    for event in sim.events[event_index:]:
        if event.entity == "svc-cart" and event.new is Status.FAULT:
            result.mark_detection(event.entity, event.at)
    _observe(sim, result)
    assert sim.engine.status("svc-cart") is Status.FAULT
    for entity in entities:
        if entity != "svc-cart":
            assert sim.engine.status(entity) is Status.HEALTHY
    sim.set_fault(False, ["svc-cart"])
    result.mark_fault_end("svc-cart", sim.now)
    sim.restart_origin("r-a")
    for entity in entities:
        result.mark_failover_start(entity, sim.now)
    for _ in range(8):
        sim.advance(1)
        for entity in entities:
            if sim.engine.status(entity) is sim.expected_status(entity):
                result.mark_failover_converged(entity, sim.now)
    _observe(sim, result)
    result.episodes = sim.engine.tracker.all_closed() + list(
        sim.engine.tracker.open_episodes.values()
    )
    result.peak_entities = sim.engine.entity_count
    result.peak_lanes = sim.engine.lane_count
    return result


def scenario_high_cardinality() -> ScenarioResult:
    """Churn through many entities; engine state must remain bounded."""
    config = EngineConfig(
        freshness_deadline=3.0,
        idle_entity_ttl=4.0,
        max_lanes_per_entity=4,
    )
    sim = DeterministicSimulator(
        ["r-a", "r-b"], [f"ent-{idx}" for idx in range(100)], config=config
    )
    result = ScenarioResult("high-cardinality", "simulator")
    for cycle in range(12):
        # Each cycle retires the whole previous set and introduces a new one.
        retired = list(sim.entities)
        for entity in retired:
            for origin in sim.origins:
                sim.truth[entity].emitting[origin] = False
        sim.entities = [f"ent-new-{cycle}-{idx}" for idx in range(100)]
        for entity in sim.entities:
            sim.truth[entity] = TruthState(
                emitting={origin: True for origin in sim.origins},
                partitioned={origin: False for origin in sim.origins},
            )
        sim.advance(5)  # enough for prior set to pass eviction TTL
        result.peak_entities = max(result.peak_entities, sim.engine.entity_count)
        result.peak_lanes = max(result.peak_lanes, sim.engine.lane_count)
    sim.advance(6)
    result.peak_entities = max(result.peak_entities, sim.engine.entity_count)
    result.peak_lanes = max(result.peak_lanes, sim.engine.lane_count)
    result.episodes = list(sim.engine.tracker.open_episodes.values())
    # Despite 1,300 distinct entities passing through, live state stays near
    # one active set (100 entities x 2 lanes) rather than growing without end.
    assert result.peak_entities <= 220, result.peak_entities
    assert result.peak_lanes <= 440, result.peak_lanes
    assert sim.engine.entity_count <= 120, sim.engine.entity_count
    return result


ALL_SCENARIOS = [
    scenario_dead_collector,
    scenario_short_gap,
    scenario_real_fault,
    scenario_no_traffic,
    scenario_failover_clobber,
    scenario_combined_chaos,
    scenario_high_cardinality,
]
