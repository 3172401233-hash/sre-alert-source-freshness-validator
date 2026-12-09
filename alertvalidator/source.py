"""Multi-process metric collector (data source).

Each source process periodically emits one UDP datagram per entity,
including heartbeats with zero traffic. Heartbeats are what let the engine
tell "no traffic" apart from "collector dead".

A small control directory drives fault injection without touching the
network namespace:

* ``<control>/<origin>.stop``     -> stop emitting (collector down)
* ``<control>/<origin>.partition``-> emit but drop locally (network split)
* ``<control>/<origin>.fault``    -> emit failing traffic (real fault)
* ``<control>/<origin>.idle``     -> emit zero-traffic heartbeats

The files are polled every loop iteration, so partitions and recoveries
take effect within one sampling period.
"""

from __future__ import annotations

import argparse
import os
import signal
import time
from pathlib import Path

from .model import Sample
from .transport import UdpSender


class MetricSource:
    def __init__(
        self,
        origin: str,
        entities: list[str],
        host: str,
        port: int,
        control_dir: str,
        interval: float = 1.0,
        epoch: int | None = None,
        traffic: float = 100.0,
        jitter: float = 0.0,
    ) -> None:
        self.origin = origin
        self.entities = list(entities)
        self.interval = interval
        self.traffic = traffic
        self.jitter = jitter
        self.epoch = int(time.time()) if epoch is None else epoch
        self._control = Path(control_dir)
        self._sender = UdpSender(host, port)
        self._seq = 0
        self._running = True

    def stop(self, *_args: object) -> None:
        self._running = False

    def _flag(self, name: str) -> bool:
        return (self._control / f"{self.origin}.{name}").exists()

    def run(self) -> None:
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)
        self._control.mkdir(parents=True, exist_ok=True)
        next_tick = time.monotonic()
        while self._running:
            if not self._flag("stop"):
                self._emit_tick()
            next_tick += self.interval
            sleep_for = next_tick - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_tick = time.monotonic()
        self._sender.close()

    def _emit_tick(self) -> None:
        partitioned = self._flag("partition")
        fault = self._flag("fault")
        idle = self._flag("idle")
        for entity in self.entities:
            traffic = 0.0 if idle else self.traffic
            error_rate = 0.9 if fault else 0.0
            sample = Sample(
                entity=entity,
                origin=self.origin,
                epoch=self.epoch,
                seq=self._seq,
                ts=time.time(),
                traffic=traffic,
                error_rate=error_rate,
            )
            self._seq += 1
            if not partitioned:
                self._sender.send(sample)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Metric collector process")
    parser.add_argument("--origin", required=True)
    parser.add_argument("--entities", required=True, help="comma separated")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--control-dir", required=True)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--epoch", type=int, default=None)
    parser.add_argument("--traffic", type=float, default=100.0)
    args = parser.parse_args(argv)
    source = MetricSource(
        origin=args.origin,
        entities=[item for item in args.entities.split(",") if item],
        host=args.host,
        port=args.port,
        control_dir=args.control_dir,
        interval=args.interval,
        epoch=args.epoch,
        traffic=args.traffic,
    )
    source.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
