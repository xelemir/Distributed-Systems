"""How chat events get to every replica.

The client handler only calls `submit(event)` and listens to `on_deliver`.
Step 1 uses LocalReplicator, which delivers at once on this server only.
Track C replaces it with a CausalReplicator (reliable causal multicast:
vector clocks, hold-back queue, NACKs) behind exactly this interface.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Callable

from threadchat.common.chat import ChatEvent
from threadchat.common.vclock import VectorClock

DeliverCallback = Callable[[ChatEvent], None]


class Replicator(ABC):
    def __init__(self) -> None:
        self._listeners: list[DeliverCallback] = []

    def on_deliver(self, callback: DeliverCallback) -> None:
        """callback(event) runs on the loop thread for every delivered event, in delivery order."""
        self._listeners.append(callback)

    @abstractmethod
    def submit(self, event: ChatEvent) -> None:
        """Multicast an event accepted from one of this server's clients."""

    @property
    @abstractmethod
    def vc(self) -> VectorClock:
        """Copy of the vector clock of everything delivered on this server."""

    def _deliver(self, event: ChatEvent) -> None:
        for callback in self._listeners:
            callback(event)


class LocalReplicator(Replicator):
    """Step 1 stand-in: no other replicas, deliver immediately."""

    def __init__(self, self_uuid: str) -> None:
        super().__init__()
        self._me = self_uuid
        self._vc: VectorClock = {self_uuid: 0}

    def submit(self, event: ChatEvent) -> None:
        self._vc[self._me] += 1
        self._deliver(event)

    @property
    def vc(self) -> VectorClock:
        return dict(self._vc)
