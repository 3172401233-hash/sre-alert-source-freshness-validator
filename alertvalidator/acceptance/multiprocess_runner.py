"""Real multi-process acceptance run.

Spawns one worker process and several collector processes, then drives
collector shutdown, network partitions, recovery, real faults and a
cross-region failover using only control files and UDP. A separate ground
truth model scores the worker's atomically-written status page, and the
worker's RSS plus entity/lane counts prove bounded resource use.
"""

from __future__ import annotations

import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import threading
from dataclasses import dataclass
from pathlib import Path

from alertvalidator.acceptance.scoring import ScenarioResult
from alertvalidator.model import Sample, Status
from alertvalidator.transport import UdpSender

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _wait_port_free(port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            probe.bind(("127.0.0.1", port))
            return
        except OSError:
            time.sleep(0.1)
        finally:
            probe.close()
    raise RuntimeError(f"UDP port {port} not available")


def _free_port() -> int:
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


@dataclass
class SourceHandle:
    origin: str
    process: subprocess.Popen
    epoch: int


@dataclass
class TruthPoint:
    at: float
    status: Status


class MultiProcessAcceptance:
    def __init__(self, workdir: str, freshness_deadline: float = 5.0) -> None:
        self.workdir = Path(workdir)
        self.control = self.workdir / "control"
        self.output = self.workdir / "worker"
        self.control.mkdir(parents=True, exist_ok=True)
        self.output.mkdir(parents=True, exist_ok=True)
        self.port = _free_port()
        self.freshness_deadline = freshness_deadline
        self.worker: subprocess.Popen | None = None
        self.sources: dict[str, SourceHandle] = {}
        self.result = ScenarioResult("multiprocess-chaos", "processes")
        self._truth: dict[str, list[TruthPoint]] = {}
        self._fault_start: dict[str, float] = {}
        self._switch_start: dict[str, float] = {}
        self._resource_stop = threading.Event()
        self._resource_thread: threading.Thread | None = None

    def set_truth(self, entities: list[str], status: Status) -> None:
        now = time.monotonic()
        for entity in entities:
            timeline = self._truth.setdefault(entity, [])
            if not timeline or timeline[-1].status is not status:
                timeline.append(TruthPoint(now, status))

    def truth_at(self, entity: str, at: float) -> Status:
        status = Status.STALE
        for point in self._truth.get(entity, ()):
            if point.at <= at:
                status = point.status
            else:
                break
        return status

    def sample_observed(self, entities: list[str], grace: float = 0.0) -> None:
        """Score the live status page against the ground-truth timeline.

        Observations within ``grace`` of a truth transition are detection
        latency rather than wrong episodes, so they are excluded from the
        episode error ratio.
        """
        now = time.monotonic()
        page = self.read_page().get("entities", {})
        for entity in entities:
            expected = self.truth_at(entity, now)
            observed = Status(page[entity]["status"]) if entity in page else Status.STALE
            if self._within_grace(entity, now, grace):
                if expected is Status.FAULT and observed is Status.FAULT:
                    self.result.mark_detection(entity, now)
                continue
            self.result.record(now, entity, observed, expected)
            if expected is Status.FAULT:
                self.result.mark_detection(entity, now)

    def wait_until(
        self, entities: list[str], expected: Status, timeout: float
    ) -> float:
        start = time.monotonic()
        deadline = start + timeout
        while time.monotonic() < deadline:
            now = time.monotonic()
            if all(self.observed(entity) is expected for entity in entities):
                for entity in entities:
                    if expected is Status.FAULT:
                        self.result.mark_detection(entity, now)
                return now - start
            time.sleep(0.15)
        raise AssertionError(
            f"expected {expected.value}, page={self.read_page().get('entities')}"
        )

    def _within_grace(self, entity: str, now: float, grace: float) -> bool:
        if grace <= 0.0:
            return False
        timeline = self._truth.get(entity, ())
        if not timeline:
            return False
        latest = timeline[-1].at
        return now - latest <= grace

    def _flag(self, origin: str, name: str, on: bool) -> None:
        path = self.control / f"{origin}.{name}"
        if on:
            path.touch()
        else:
            path.unlink(missing_ok=True)

    def start(self) -> None:
        _wait_port_free(self.port)
        cmd = [
            sys.executable,
            "-m",
            "alertvalidator.worker",
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--output-dir",
            str(self.output),
            "--freshness-deadline",
            str(self.freshness_deadline),
            "--sweep-interval",
            "0.25",
        ]
        self.worker = subprocess.Popen(
            cmd,
            stdout=open(self.workdir / "worker.log", "wb"),
            stderr=subprocess.STDOUT,
            cwd=str(PROJECT_ROOT),
        )
        self._wait_status_page()
        self.start_resource_sampler()

    def add_source(
        self, origin: str, entities: list[str], interval: float = 0.5
    ) -> None:
        epoch = int(time.time() * 1000) % 1_000_000 + len(self.sources)
        cmd = [
            sys.executable,
            "-m",
            "alertvalidator.source",
            "--origin",
            origin,
            "--entities",
            ",".join(entities),
            "--host",
            "127.0.0.1",
            "--port",
            str(self.port),
            "--control-dir",
            str(self.control),
            "--interval",
            str(interval),
            "--epoch",
            str(epoch),
        ]
        process = subprocess.Popen(
            cmd,
            stdout=open(self.workdir / f"source-{origin}.log", "wb"),
            stderr=subprocess.STDOUT,
            cwd=str(PROJECT_ROOT),
        )
        self.sources[origin] = SourceHandle(origin, process, epoch)

    def _wait_status_page(self, timeout: float = 5.0) -> dict:
        page_path = self.output / "status.json"
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if page_path.exists():
                try:
                    return json.loads(page_path.read_text())
                except json.JSONDecodeError:
                    pass
            time.sleep(0.1)
        raise RuntimeError("worker never published status.json")

    def read_page(self) -> dict:
        try:
            return json.loads((self.output / "status.json").read_text())
        except (FileNotFoundError, json.JSONDecodeError):
            return {"entities": {}}

    def observed(self, entity: str) -> Status:
        page = self.read_page()
        record = page.get("entities", {}).get(entity)
        return Status(record["status"]) if record else Status.STALE

    def wait_for_fresh_origin(
        self, entity: str, origin: str, timeout: float, phase: str
    ) -> float:
        start = time.monotonic()
        deadline = start + timeout
        while time.monotonic() < deadline:
            record = self.read_page().get("entities", {}).get(entity)
            if record and origin in record.get("fresh_origins", []):
                return time.monotonic() - start
            time.sleep(0.1)
        page = self.read_page()
        raise AssertionError(
            f"{phase}: {entity} never saw fresh origin {origin}; page={page}"
        )

    def expect(self, entity: str, expected: Status, timeout: float, phase: str) -> float:
        start = time.monotonic()
        deadline = start + timeout
        while time.monotonic() < deadline:
            if self.observed(entity) is expected:
                return time.monotonic() - start
            time.sleep(0.2)
        raise AssertionError(
            f"{phase}: {entity} expected {expected.value}, "
            f"got {self.observed(entity).value}"
        )

    def _sample_for(self, duration: float, entities: list[str], grace: float) -> None:
        end = time.monotonic() + duration
        while time.monotonic() < end:
            self.sample_observed(entities, grace=grace)
            time.sleep(0.25)

    def run_phases(self, entities: list[str]) -> None:
        origin_a, origin_b, origin_c = "region-a", "region-b", "region-c"
        entity = entities[0]

        # Phase 0: healthy baseline from three independent collectors.
        self.wait_until(entities, Status.HEALTHY, 10.0)
        for name in entities:
            for origin in (origin_a, origin_b, origin_c):
                self.wait_for_fresh_origin(name, origin, 10.0, "baseline")
        self.set_truth(entities, Status.HEALTHY)
        self._sample_for(2.0, entities, grace=0.0)
        assert self.observed(entity) is Status.HEALTHY

        # Phase 1: one collector stops. Entity stays healthy via others;
        # then all remaining collectors stop and STALE must replace health.
        self._flag(origin_a, "stop", True)
        self._sample_for(1.5, entities, grace=0.0)
        assert self.observed(entity) is Status.HEALTHY
        self._flag(origin_b, "stop", True)
        self._flag(origin_c, "stop", True)
        stale_start = time.monotonic()
        for name in entities:
            self.result.mark_stale_start(name, stale_start)
        self.set_truth(entities, Status.STALE)
        latency = self.expect(entity, Status.STALE, 12.0, "all collectors stopped")
        for name in entities:
            self.result.mark_stale_detected(name, time.monotonic())
        assert latency <= 15.0, latency
        self._sample_for(2.0, entities, grace=self.freshness_deadline)
        # Hard invariant: once the deadline passed, stale is never healthy.
        assert self.result.stale_as_healthy == 0

        # Phase 2: recovery through a short partition gap. No false episode
        # may be opened while the gap stays inside the freshness deadline.
        self._flag(origin_b, "stop", False)
        self._flag(origin_b, "partition", True)
        # Gap stays below the freshness deadline: truth stays HEALTHY.
        self.set_truth(entities, Status.HEALTHY)
        time.sleep(2.0)
        self._flag(origin_b, "partition", False)
        self.expect(entity, Status.HEALTHY, 12.0, "brief partition recovery")
        self._sample_for(2.0, entities, grace=self.freshness_deadline)

        # Phase 3: genuine service fault on the only live collector.
        self._flag(origin_b, "fault", True)
        self.set_truth(entities, Status.FAULT)
        fault_start = time.monotonic()
        for name in entities:
            self.result.mark_fault_start(name, fault_start)
        detection = self.expect(entity, Status.FAULT, 12.0, "real fault")
        for name in entities:
            self.result.mark_detection(name, time.monotonic())
        assert detection <= 15.0, detection
        self._sample_for(2.0, entities, grace=15.0)
        self._flag(origin_b, "fault", False)
        self.set_truth(entities, Status.HEALTHY)
        for name in entities:
            self.result.mark_fault_end(name, time.monotonic())
        self.expect(entity, Status.HEALTHY, 12.0, "fault recovery")

        # Phase 4: no-traffic service must read IDLE, not FAULT/STALE.
        self._flag(origin_b, "idle", True)
        self.set_truth(entities, Status.IDLE)
        self.expect(entity, Status.IDLE, 12.0, "no traffic")
        self._sample_for(2.0, entities, grace=self.freshness_deadline)
        self._flag(origin_b, "idle", False)
        self.set_truth(entities, Status.HEALTHY)
        self.expect(entity, Status.HEALTHY, 12.0, "traffic resumes")

        # Phase 5: cross-region failover plus an old copied datagram.
        self._flag(origin_b, "stop", True)
        self._flag(origin_c, "stop", False)
        switch_start = time.monotonic()
        for name in entities:
            self.result.mark_failover_start(name, switch_start)
        self.wait_until(entities, Status.HEALTHY, 12.0)
        for name in entities:
            self.wait_for_fresh_origin(name, origin_c, 12.0, "failover new region")
        for name in entities:
            self.result.mark_failover_converged(name, time.monotonic())
        convergence = time.monotonic() - switch_start
        assert convergence <= 30.0, convergence
        self._send_obsolete_copy(entity, origin_a)
        time.sleep(1.0)
        assert self.observed(entity) is Status.HEALTHY
        record = self.read_page()["entities"][entity]
        assert origin_c in record["fresh_origins"]
        self._sample_for(2.0, entities, grace=30.0)

    def _send_obsolete_copy(self, entity: str, origin: str) -> None:
        handle = self.sources[origin]
        # Sequence 0 is older than anything the lane accepted; the worker's
        # watermark must reject it and preserve the new region's state.
        stale = Sample(
            entity=entity,
            origin=origin,
            epoch=handle.epoch,
            seq=0,
            ts=time.time() - 60.0,
            traffic=100.0,
            error_rate=0.0,
        )
        sender = UdpSender("127.0.0.1", self.port)
        sender.send(stale)
        sender.close()

    def sample_resources(self) -> None:
        assert self.worker is not None
        page = self.read_page()
        counters = page.get("counters", {})
        self.result.peak_entities = max(
            self.result.peak_entities, int(counters.get("entity_count", 0))
        )
        self.result.peak_lanes = max(
            self.result.peak_lanes, int(counters.get("lane_count", 0))
        )
        status = Path(f"/proc/{self.worker.pid}/status")
        if status.exists():
            for line in status.read_text().splitlines():
                if line.startswith("VmRSS:"):
                    self.result.peak_rss_kb = max(
                        self.result.peak_rss_kb, int(line.split()[1])
                    )

    def start_resource_sampler(self) -> None:
        if self._resource_thread is not None:
            return

        def loop() -> None:
            while not self._resource_stop.wait(0.2):
                try:
                    self.sample_resources()
                except (AssertionError, OSError):
                    pass

        self._resource_thread = threading.Thread(
            target=loop, name="mp-resource-sampler", daemon=True
        )
        self._resource_thread.start()

    def stop_resource_sampler(self) -> None:
        self._resource_stop.set()
        if self._resource_thread is not None:
            self._resource_thread.join(timeout=1.0)
            self._resource_thread = None

    def collect_episodes(self) -> None:
        path = self.output / "alerts.jsonl"
        if not path.exists():
            return
        from alertvalidator.model import Episode

        open_start: dict[str, tuple[Status, float]] = {}
        for line in path.read_text().splitlines():
            record = json.loads(line)
            entity = record["entity"]
            new = Status(record["new"])
            previous = open_start.pop(entity, None)
            if previous is not None:
                old_kind, start = previous
                self.result.episodes.append(
                    Episode(entity, old_kind, start, record["at"])
                )
            open_start[entity] = (new, float(record["at"]))
        end = time.monotonic()
        for entity, (kind, start) in open_start.items():
            self.result.episodes.append(
                Episode(entity, kind, start, end)
            )

    def stop(self) -> None:
        self.stop_resource_sampler()
        for handle in self.sources.values():
            handle.process.terminate()
        if self.worker is not None:
            self.worker.terminate()
        for handle in self.sources.values():
            try:
                handle.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                handle.process.kill()
        if self.worker is not None:
            try:
                self.worker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.worker.kill()


def run_multiprocess_acceptance(
    base_dir: str | None = None,
    entities: int = 3,
    keep_dir: bool = False,
) -> ScenarioResult:
    temp_dir = base_dir or tempfile.mkdtemp(prefix="alertvalidator-mp-")
    harness = MultiProcessAcceptance(temp_dir)
    names = [f"svc-mp-{idx}" for idx in range(entities)]
    try:
        harness.start()
        harness.add_source("region-a", names)
        harness.add_source("region-b", names)
        harness.add_source("region-c", names)
        harness.run_phases(names)
        for _ in range(5):
            harness.sample_resources()
            time.sleep(0.2)
        harness.collect_episodes()
    finally:
        harness.stop()
        if not keep_dir and base_dir is None:
            shutil.rmtree(temp_dir, ignore_errors=True)
    return harness.result
