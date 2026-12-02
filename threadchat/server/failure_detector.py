"""Heartbeat timeout failure detector (practice 04, p. 23; lecture 11, p. 1).

Missing UDP heartbeats raise suspicion. ThreadChat checks the suspect over TCP
before membership acts. Both timeouts can be wrong, so this is an unreliable
failure detector.
"""

from __future__ import annotations

from collections.abc import Callable
from itertools import count

from threadchat.common.config import HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, SERVER_PROBE_TIMEOUT
from threadchat.common.env import Env, Origin
from threadchat.common.ids import NodeAddr
from threadchat.common.loop import TimerHandle
from threadchat.common.messages import DatagramTooLarge, MsgType, encode_datagram, make
from threadchat.common.vclock import VectorClock
from threadchat.common.view import GroupView


class FailureDetector:
    def __init__(self, env: Env, on_unreachable: Callable[[NodeAddr], None],
                 delivered_clock: Callable[[], VectorClock] = dict,
                 copied_clock: Callable[[], VectorClock] = dict, *,
                 prepared_peer: Callable[[str], NodeAddr | None] = lambda uuid: None) -> None:
        self.env = env
        self.me = env.self_addr.uuid
        self.log = env.log.child("failure")
        self._on_unreachable = on_unreachable
        self._delivered_clock = delivered_clock
        self._copied_clock = copied_clock
        self._prepared_peer = prepared_peer
        self._view = GroupView.initial(env.self_addr)
        self._last_heard: dict[str, float] = {}
        self._probe_ids = count(1)
        self._probes: dict[str, tuple[int, TimerHandle]] = {}
        self._unreachable: set[str] = set()
        env.on(MsgType.HEARTBEAT, self._on_heartbeat)
        env.on(MsgType.SERVER_PROBE, self._on_probe)
        env.on(MsgType.SERVER_ALIVE, self._on_alive)

    @property
    def suspects(self) -> set[str]:
        return self._probes.keys() | self._unreachable

    def is_unreachable(self, uuid: str) -> bool:
        return uuid in self._unreachable

    def watch(self, view: GroupView) -> None:
        """Monitor the installed view and discard evidence from the previous version."""
        for _, timer in self._probes.values():
            self.env.cancel(timer)
        self._probes.clear()
        self._unreachable.clear()
        self._view = view
        self._last_heard = dict.fromkeys((peer.uuid for peer in view.others(self.me)), self.env.now())

    def start(self) -> None:
        self._tick()

    # --- UDP heartbeats ----------------------------------------------------------------------

    def _tick(self) -> None:
        peers = self._view.others(self.me)
        msg = make(MsgType.HEARTBEAT, self.me, self._view.version, vc=self._delivered_clock())
        copied = self._copied_clock()
        if copied:
            msg["copied"] = copied
        try:
            encode_datagram(msg)
        except DatagramTooLarge:
            # Keep UDP liveness working even if retained origins make the ACK vector large.
            for peer in peers:
                self.env.send_tcp(peer, msg)
            msg = make(MsgType.HEARTBEAT, self.me, self._view.version)
        deadline = self.env.now() - HEARTBEAT_INTERVAL * HEARTBEAT_MISSES
        for peer in peers:
            self.env.send_udp(peer, msg)
            if self._last_heard[peer.uuid] <= deadline and peer.uuid not in self._probes:
                self._probe(peer)
        self.env.call_later(HEARTBEAT_INTERVAL, self._tick)

    def _on_heartbeat(self, msg: dict, origin: Origin) -> None:
        src = msg.get("src")
        if (origin.kind == "udp" and msg.get("view") == self._view.version
                and isinstance(src, str) and src in self._last_heard):
            self._heard(src)

    # --- TCP liveness check -------------------------------------------------------------------

    def _probe(self, peer: NodeAddr) -> None:
        if peer.uuid not in self._unreachable:
            self.log.info("suspect %s: missed heartbeats, probing over TCP", peer.label)
        probe = next(self._probe_ids)
        timer = self.env.call_later(SERVER_PROBE_TIMEOUT, self._probe_failed, peer, probe)
        self._probes[peer.uuid] = (probe, timer)
        self.env.send_tcp(peer, make(MsgType.SERVER_PROBE, self.me, self._view.version, probe=probe),
                          on_fail=self._on_send_failed)

    def _on_probe(self, msg: dict, origin: Origin) -> None:
        src, probe = msg.get("src"), msg.get("probe")
        if origin.kind != "tcp" or not isinstance(src, str) or type(probe) is not int:
            return
        # The snapshot names the old members even when WELCOME has not arrived.
        peer = self._view.get(src) or self._prepared_peer(src)
        if peer is not None and peer.uuid != self.me:
            # A peer can be alive while installing a different view. Echo its original tag.
            self.env.send_tcp(peer, make(MsgType.SERVER_ALIVE, self.me, msg.get("view"), probe=probe))

    def _on_alive(self, msg: dict, origin: Origin) -> None:
        src = msg.get("src")
        if origin.kind != "tcp" or msg.get("view") != self._view.version or not isinstance(src, str):
            return
        pending = self._probes.get(src)
        if pending is not None and msg.get("probe") == pending[0]:
            self._heard(src)

    def _on_send_failed(self, peer: NodeAddr, msg: dict) -> None:
        self._probe_failed(peer, msg["probe"])

    def _probe_failed(self, peer: NodeAddr, probe: int) -> None:
        pending = self._probes.get(peer.uuid)
        if pending is None or pending[0] != probe:
            return
        _, timer = self._probes.pop(peer.uuid)
        self.env.cancel(timer)
        if peer.uuid not in self._unreachable:
            self.log.warning("suspect %s: no TCP probe reply", peer.label)
        self._unreachable.add(peer.uuid)
        self._on_unreachable(peer)

    def _heard(self, src: str) -> None:
        self._last_heard[src] = self.env.now()
        pending = self._probes.pop(src, None)
        if pending is not None:
            self.env.cancel(pending[1])
        self._unreachable.discard(src)
