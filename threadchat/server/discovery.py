"""Server discovery by UDP broadcast (practice 04, pp. 10 and 18–22).

Every server announces itself at startup, listens for new announcements and
replies directly with its own address. The addresses learned here are local
observations. The leader-maintained group view is a separate step (p. 12).
"""

from __future__ import annotations

from collections.abc import Callable

from threadchat.common.config import DISCOVERY_ATTEMPTS, DISCOVERY_INTERVAL
from threadchat.common.env import Env, Origin
from threadchat.common.ids import NodeAddr
from threadchat.common.messages import MsgType, make


class ServerDiscovery:
    def __init__(self, env: Env, on_hello: Callable[[NodeAddr], None] | None = None) -> None:
        self.env = env
        self.me = env.self_addr
        self.log = env.log.child("discovery")
        self._peers: dict[str, NodeAddr] = {}
        self._on_peer_hello = on_hello
        env.on(MsgType.HELLO, self._on_hello)
        env.on(MsgType.HELLO_REPLY, self._on_reply)

    @property
    def peers(self) -> tuple[NodeAddr, ...]:
        """Servers heard so far, keyed by UUID even when they share an IP."""
        return tuple(sorted(self._peers.values()))

    def start(self, *, awaiting_admission: Callable[[], bool] | None = None) -> None:
        self._announce(DISCOVERY_ATTEMPTS, awaiting_admission)

    def _announce(self, remaining: int, awaiting_admission: Callable[[], bool] | None) -> None:
        waiting = awaiting_admission is not None and awaiting_admission()
        if remaining <= 0 and not waiting:
            return
        self.env.broadcast(make(MsgType.HELLO, self.me.uuid, node=self.me.to_dict()))
        # During a join, keep announcing until the leader installs a view for us.
        if remaining > 1 or waiting:
            self.env.call_later(DISCOVERY_INTERVAL, self._announce, remaining - 1, awaiting_admission)

    def _on_hello(self, msg: dict, origin: Origin) -> None:
        if origin.kind != "broadcast" or origin.addr is None:
            return
        peer = self._remember(msg)
        if peer is None:
            return
        reply = make(MsgType.HELLO_REPLY, self.me.uuid, node=self.me.to_dict())
        self.env.send_udp(origin.addr, reply)
        if self._on_peer_hello is not None:
            self._on_peer_hello(peer)

    def _on_reply(self, msg: dict, origin: Origin) -> None:
        if origin.kind == "udp":
            self._remember(msg)

    def _remember(self, msg: dict) -> NodeAddr | None:
        src = msg.get("src")
        if not isinstance(src, str) or not src or src == self.me.uuid:
            return None  # broadcast can come back to its sender
        try:
            peer = NodeAddr.from_dict(msg["node"])
        except (KeyError, TypeError, ValueError):
            return None
        if peer.uuid != src:
            return None
        if src not in self._peers:
            self.log.info("found %s at %s:%d", peer.label, *peer.tcp_addr)
        self._peers[src] = peer
        return peer
