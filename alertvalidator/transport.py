"""UDP wire transport with explicit partition control.

Datagrams carry a text protocol so failures can be inspected with ordinary
tools. Each collector (origin) owns one monotonic (epoch, seq) series; the
worker validates that series per lane, which makes duplication, reordering
and replay detectable end to end.
"""

from __future__ import annotations

import json
import math
import socket

from .model import Sample

MAGIC = "avs1"


def encode(sample: Sample) -> bytes:
    payload = {
        "m": MAGIC,
        "e": sample.entity,
        "o": sample.origin,
        "ep": sample.epoch,
        "s": sample.seq,
        "t": sample.ts,
        "tr": sample.traffic,
        "er": sample.error_rate,
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def decode(data: bytes) -> Sample | None:
    try:
        payload = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict) or payload.get("m") != MAGIC:
        return None
    try:
        entity = payload["e"]
        origin = payload["o"]
        epoch = payload["ep"]
        seq = payload["s"]
        ts = float(payload["t"])
        traffic = float(payload["tr"])
        error_rate = float(payload["er"])
        if not isinstance(entity, str) or not entity:
            return None
        if not isinstance(origin, str) or not origin:
            return None
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            return None
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 0:
            return None
        if not all(math.isfinite(value) for value in (ts, traffic, error_rate)):
            return None
        if traffic < 0.0 or not 0.0 <= error_rate <= 1.0:
            return None
        return Sample(
            entity=entity,
            origin=origin,
            epoch=epoch,
            seq=seq,
            ts=ts,
            traffic=traffic,
            error_rate=error_rate,
        )
    except (KeyError, TypeError, ValueError):
        return None


def bind_worker(host: str, port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    # A large receive buffer protects the bounded-resource test from bursts.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    sock.bind((host, port))
    sock.setblocking(False)
    return sock


class UdpSender:
    def __init__(self, host: str, port: int) -> None:
        self._addr = (host, port)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def send(self, sample: Sample) -> None:
        self._sock.sendto(encode(sample), self._addr)

    def close(self) -> None:
        self._sock.close()
