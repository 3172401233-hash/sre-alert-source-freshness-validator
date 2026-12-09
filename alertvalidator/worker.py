"""Real worker process: UDP ingest, sweep loop, status page and alerts."""

from __future__ import annotations

import argparse
import json
import os
import tempfile
import time
from pathlib import Path

from .config import EngineConfig
from .engine import ValidationEngine
from .transport import bind_worker, decode


def _atomic_write_json(path: Path, payload: object) -> None:
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=".tmp-", suffix=".json")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"))
            handle.write("\n")
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except FileNotFoundError:
            pass
        raise


class Worker:
    def __init__(
        self,
        host: str,
        port: int,
        output_dir: str,
        config: EngineConfig | None = None,
    ) -> None:
        self.config = config or EngineConfig()
        self._output = Path(output_dir)
        self._output.mkdir(parents=True, exist_ok=True)
        self.engine = ValidationEngine(self.config, clock=time.monotonic)
        self._sock = bind_worker(host, port)
        self._running = True
        self._last_status_write = 0.0
        self.alert_log = self._output / "alerts.jsonl"
        self.status_page = self._output / "status.json"

    def stop(self, *_args: object) -> None:
        self._running = False

    def run(self) -> None:
        import signal

        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        next_sweep = time.monotonic()
        while self._running:
            self._drain_socket()
            now = time.monotonic()
            if now >= next_sweep:
                events = self.engine.sweep(now)
                self._process_events(events)
                next_sweep = now + self.config.sweep_interval
                if (
                    events
                    or now - self._last_status_write
                    >= self.config.status_page_interval
                ):
                    self._write_status_page(now)
                    self._last_status_write = now
            time.sleep(0.05)
        self._process_events(self.engine.sweep(time.monotonic()))
        self._write_status_page(time.monotonic())
        self._sock.close()

    def _drain_socket(self) -> None:
        while True:
            try:
                data, _addr = self._sock.recvfrom(65535)
            except BlockingIOError:
                return
            except OSError:
                return
            sample = decode(data)
            if sample is not None:
                self.engine.ingest(sample)

    def _process_events(self, events: list) -> None:
        if not events:
            return
        with self.alert_log.open("a", encoding="utf-8") as handle:
            for event in events:
                record = {
                    "at": event.at,
                    "entity": event.entity,
                    "old": None if event.old is None else event.old.value,
                    "new": event.new.value,
                    "fresh_origins": list(event.fresh_origins),
                    "stale_origins": list(event.stale_origins),
                }
                handle.write(json.dumps(record, separators=(",", ":")) + "\n")

    def _write_status_page(self, now: float) -> None:
        payload = {
            "generated_at": now,
            "entities": self.engine.snapshot(),
            "faults": sorted(self.engine.open_faults()),
            "stale": sorted(self.engine.stale_entities()),
            "error_budget_burn": self.engine.error_budget_burn(now),
            "counters": {
                "accepted": self.engine.ingest_accepted,
                "rejected": self.engine.ingest_rejected,
                "reject_reasons": self.engine.reject_reasons,
                "entity_count": self.engine.entity_count,
                "lane_count": self.engine.lane_count,
                "entity_evictions": self.engine.entity_evictions,
                "episodes": dict(
                    (status.value, count)
                    for status, count in self.engine.tracker.counters.items()
                ),
            },
        }
        _atomic_write_json(self.status_page, payload)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Alert validation worker")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--freshness-deadline", type=float, default=5.0)
    parser.add_argument("--sweep-interval", type=float, default=0.5)
    args = parser.parse_args(argv)
    worker = Worker(
        host=args.host,
        port=args.port,
        output_dir=args.output_dir,
        config=EngineConfig(
            freshness_deadline=args.freshness_deadline,
            sweep_interval=args.sweep_interval,
        ),
    )
    worker.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
