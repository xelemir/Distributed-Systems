"""Fault injection for the demo and for tests.

Applied to outgoing UDP (multicast, heartbeats, NACKs, discovery), which is
where omission faults happen. Hard crashes are the console command `crash`.

    --drop 0.3            drop 30 % of all outgoing datagrams
    --delay-to S2:2000    delay every datagram to S2 by 2000 ms
"""

from __future__ import annotations

import random
import threading


class FaultInjector:
    def __init__(self, drop: float = 0.0, delays: dict[str, float] | None = None,
                 seed: int | None = None) -> None:
        self._lock = threading.Lock()
        self._rng = random.Random(seed)
        self.drop = drop
        self.delays: dict[str, float] = dict(delays or {})  # peer name or uuid prefix -> seconds
        self.dropped = 0
        self.sent = 0

    def set_drop(self, probability: float) -> None:
        if not 0.0 <= probability <= 1.0:
            raise ValueError("drop probability must be between 0 and 1")
        with self._lock:
            self.drop = probability

    def set_delay(self, peer: str, seconds: float) -> None:
        with self._lock:
            if seconds > 0:
                self.delays[peer] = seconds
            else:
                self.delays.pop(peer, None)

    def clear(self) -> None:
        with self._lock:
            self.drop = 0.0
            self.delays.clear()

    def decide(self, *peer_keys: str) -> float | None:
        """None if the datagram should be dropped, else the delay in seconds.

        `peer_keys` are the destination's name and uuid (any of them may match
        a configured delay; a uuid matches by prefix).
        """
        with self._lock:
            self.sent += 1
            if self.drop and self._rng.random() < self.drop:
                self.dropped += 1
                return None
            for key, delay in self.delays.items():
                if any(k and (k == key or k.startswith(key)) for k in peer_keys):
                    return delay
            return 0.0

    def describe(self) -> str:
        with self._lock:
            delays = ", ".join(f"{k}:{int(v * 1000)}ms" for k, v in self.delays.items()) or "none"
            return f"drop={self.drop:.0%} delays={delays} dropped={self.dropped}/{self.sent}"


def parse_delay(spec: str) -> tuple[str, float]:
    """'S2:2000' -> ('S2', 2.0)."""
    peer, _, ms = spec.rpartition(":")
    if not peer or not ms.isdigit():
        raise ValueError(f"expected NAME:MILLISECONDS, got {spec!r}")
    return peer, int(ms) / 1000.0
