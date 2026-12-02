"""Reliable causal multicast (lecture 10, PDF pp. 86–110 and 180–196).

ThreadChat sends one UDP datagram per peer in the current view. Heartbeats
carry cumulative ACKs for each origin, and NACKs recover missed messages.
Birman's vector timestamps decide when received events can be delivered.
The public chat prefix waits for a second replica (lecture 13, pp. 15–17).
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Callable

from threadchat.common.chat import ChatEvent
from threadchat.common.config import HEARTBEAT_INTERVAL, NACK_BATCH
from threadchat.common.env import Env, Origin
from threadchat.common.ids import NodeAddr, short
from threadchat.common.messages import DatagramTooLarge, MsgType, encode_datagram, make
from threadchat.common.vclock import VectorClock, merge
from threadchat.common.view import GroupView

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
    """Single-server adapter: deliver immediately without a network."""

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


@dataclass(frozen=True)
class _StampedEvent:
    event: ChatEvent
    vc: VectorClock

    @property
    def key(self) -> tuple[str, int]:
        return self.event.server, self.vc[self.event.server]


class CausalReplicator(Replicator):
    def __init__(self, env: Env, get_view: Callable[[], GroupView]) -> None:
        super().__init__()
        self.env = env
        self.me = env.self_addr.uuid
        self.get_view = get_view
        self.log = env.log.child("multicast")
        self._vc: VectorClock = {self.me: 0}
        self._visible_vc: VectorClock = {}
        self._visible_order: list[tuple[str, int]] = []
        self._visible_listeners: list[DeliverCallback] = []
        self._peer_acks: dict[str, VectorClock] = {}
        self._peer_copies: dict[str, VectorClock] = {}
        self._copied_vc: VectorClock = {}
        self._unconfirmed: dict[tuple[str, int], _StampedEvent] = {}
        self._publishing = False
        self._replicated = len(get_view()) > 1
        # Keep original envelopes for retransmission, including after the origin leaves.
        self._records: dict[tuple[str, int], _StampedEvent] = {}
        self._known_ids: set[str] = set()
        self._holdback: dict[tuple[str, int], _StampedEvent] = {}
        self._last_nack: dict[tuple[str, str], float] = {}
        env.on(MsgType.MCAST, self._on_multicast)
        env.on(MsgType.NACK, self._on_nack)
        env.on(MsgType.HEARTBEAT, self._on_heartbeat)

    @property
    def vc(self) -> VectorClock:
        return dict(self._vc)

    @property
    def pending_count(self) -> int:
        return len(self._holdback)

    @property
    def visible_vc(self) -> VectorClock:
        return dict(self._visible_vc)

    @property
    def copied_vc(self) -> VectorClock:
        """Delivered prefix for which this replica has seen a second copy."""
        return dict(self._copied_vc)

    @property
    def unconfirmed_count(self) -> int:
        return len(self._unconfirmed)

    def on_visible(self, callback: DeliverCallback) -> None:
        """Notify the client-facing log of each newly visible event."""
        self._visible_listeners.append(callback)

    def has_delivered(self, req_id: str) -> bool:
        return req_id in self._known_ids

    def view_changed(self, view: GroupView) -> None:
        # A server that has joined a replicated group never falls back to local OKs.
        self._replicated |= len(view) > 1
        self._peer_acks = {uuid: clock for uuid, clock in self._peer_acks.items() if view.contains(uuid)}
        self._peer_copies = {uuid: clock for uuid, clock in self._peer_copies.items() if view.contains(uuid)}
        self._publish_ready()

    # --- multicast and causal delivery --------------------------------------------------------

    def submit(self, event: ChatEvent) -> None:
        if event.server != self.me:
            raise ValueError("a local event must name this server as its origin")
        clock = self.vc
        clock[self.me] += 1
        stamped = _StampedEvent(event, clock)
        self._records[stamped.key] = stamped
        view = self.get_view()
        self._send(stamped, view.others(self.me), view.version)
        # Birman delivers a locally multicast event immediately (Fig. 11.16).
        self._release(stamped)

    def _on_multicast(self, msg: dict, origin: Origin) -> None:
        peer = self._sender(msg, origin)
        clock = self._clock(msg)
        sender = msg.get("origin")
        if peer is None or clock is None or not isinstance(sender, str) or sender == self.me:
            return
        seq = clock.get(sender, 0)
        key = (sender, seq)
        if seq <= 0:
            return
        try:
            event = ChatEvent.from_dict(msg["event"])
        except (KeyError, TypeError, ValueError):
            return
        if event.server != sender:
            return

        # An original send or a retransmit proves that the sending peer holds the causal record.
        self._remember_ack(peer.uuid, clock)
        if seq <= self._vc.get(sender, 0) or key in self._records:
            self._publish_ready()
            return
        stamped = _StampedEvent(event, clock)
        self._records[key] = stamped
        self._holdback[key] = stamped
        if not self._ready(stamped):
            self.log.debug("holding %s/%d pending causal predecessors", short(sender), seq)
        self._drain()
        self._request_missing(peer, clock)

    @staticmethod
    def _follows(stamped: _StampedEvent, frontier: VectorClock) -> bool:
        # Birman's two conditions (Fig. 11.16): the next origin sequence and all other dependencies.
        sender, seq = stamped.key
        return seq == frontier.get(sender, 0) + 1 and all(
            count <= frontier.get(peer, 0) for peer, count in stamped.vc.items() if peer != sender
        )

    def _ready(self, stamped: _StampedEvent) -> bool:
        return self._follows(stamped, self._vc)

    def _drain(self) -> None:
        while self._holdback:
            ready = next((key for key, event in self._holdback.items() if self._ready(event)), None)
            if ready is None:
                return
            self._release(self._holdback.pop(ready))

    def _release(self, stamped: _StampedEvent) -> None:
        sender, seq = stamped.key
        self._vc[sender] = seq
        self._known_ids.add(stamped.event.id)
        self._unconfirmed[stamped.key] = stamped
        self._deliver(stamped.event)
        self._publish_ready()

    # --- client visibility -------------------------------------------------------------------

    def _remember_ack(self, peer: str, clock: VectorClock) -> None:
        self._peer_acks[peer] = merge(self._peer_acks.get(peer, {}), clock)

    def _confirmed_frontier(self) -> VectorClock:
        view = self.get_view()
        self._replicated |= len(view) > 1
        if not self._replicated:
            return self._vc
        copies: VectorClock = {}
        confirmed: VectorClock = {}
        peers = view.others(self.me)
        for peer in peers:
            copies = merge(copies, self._peer_acks.get(peer.uuid, {}))
            confirmed = merge(confirmed, self._peer_copies.get(peer.uuid, {}))
        common = {origin: min(seq, copies.get(origin, 0)) for origin, seq in self._vc.items()}
        self._copied_vc = merge(self._copied_vc, common)
        # Both replicas can recognize a client-visible write as confirmed after either crashes.
        return confirmed if peers else self._copied_vc

    def _publish_ready(self) -> None:
        if self._publishing:
            return
        self._publishing = True
        try:
            while True:
                frontier = self._confirmed_frontier()
                ready = [key for key in self._unconfirmed if key[1] <= frontier.get(key[0], 0)]
                if not ready:
                    break
                # Each peer clock covers a causal prefix. Preserve local delivery order within the union.
                for sender, seq in ready:
                    stamped = self._unconfirmed.pop((sender, seq))
                    self._visible_vc[sender] = seq
                    self._visible_order.append((sender, seq))
                    for callback in self._visible_listeners:
                        callback(stamped.event)
        finally:
            self._publishing = False

    # --- state transfer (lecture 13, PDF pp. 8 and 28) -----------------------------------------

    def export_snapshot(self) -> tuple[VectorClock, list[dict]]:
        records = [self._records[key] for key in self._visible_order]
        return self.visible_vc, [{"event": record.event.to_dict(), "vc": record.vc} for record in records]

    def install_snapshot(self, cutoff: VectorClock, records: list[dict]) -> bool:
        """Validate the full prefix before merging it into the receiver's causal stream."""
        if self._clock({"vc": cutoff}) is None:
            return False
        frontier: VectorClock = {}
        additions: list[_StampedEvent] = []
        for record in records:
            if not isinstance(record, dict):
                return False
            clock = self._clock(record)
            try:
                event = ChatEvent.from_dict(record["event"])
            except (KeyError, TypeError, ValueError):
                return False
            if clock is None or not isinstance(event.server, str) or event.server not in clock:
                return False
            if (not isinstance(event.id, str) or not event.id or not isinstance(event.author, str)
                    or any(value is not None and not isinstance(value, str)
                           for value in (event.channel, event.target, event.text))):
                return False
            stamped = _StampedEvent(event, clock)
            sender, seq = stamped.key
            if not self._follows(stamped, frontier):
                return False
            frontier[sender] = seq
            existing = self._records.get(stamped.key)
            if existing is None:
                additions.append(stamped)
            elif existing.vc != clock or existing.event.to_dict() != event.to_dict():
                return False
        if frontier != {sender: seq for sender, seq in cutoff.items() if seq}:
            return False
        # The snapshot donor held the full prefix. Keep any events already received locally.
        self._replicated = True
        for stamped in additions:
            self._records[stamped.key] = stamped
            self._holdback[stamped.key] = stamped
        self._drain()
        self._copied_vc = merge(self._copied_vc, frontier)
        self._publish_ready()
        return True

    # --- gap detection and retransmission ----------------------------------------------------

    def _on_heartbeat(self, msg: dict, origin: Origin) -> None:
        peer = self._sender(msg, origin)
        clock = self._clock(msg)
        if peer is not None and clock is not None:
            self._remember_ack(peer.uuid, clock)
            copied = self._clock(msg, "copied")
            if copied is not None:
                self._peer_copies[peer.uuid] = merge(self._peer_copies.get(peer.uuid, {}), copied)
            self._publish_ready()
            self._request_missing(peer, clock)

    def _request_missing(self, peer: NodeAddr, advertised: VectorClock) -> None:
        now = self.env.now()
        version = self.get_view().version
        for sender, latest in advertised.items():
            first = self._vc.get(sender, 0) + 1
            if sender == self.me or latest < first:
                continue
            request = (peer.uuid, sender)
            if now - self._last_nack.get(request, -HEARTBEAT_INTERVAL) < HEARTBEAT_INTERVAL:
                continue
            missing = [seq for seq in range(first, min(latest + 1, first + NACK_BATCH))
                       if (sender, seq) not in self._records]
            if missing:
                self._last_nack[request] = now
                self.log.debug("NACK %s/%s to %s", short(sender), missing, peer.label)
                self.env.send_udp(peer, make(MsgType.NACK, self.me, version, origin=sender, seqs=missing))

    def _on_nack(self, msg: dict, origin: Origin) -> None:
        peer = self._sender(msg, origin)
        sender, seqs = msg.get("origin"), msg.get("seqs")
        if peer is None or not isinstance(sender, str) or not isinstance(seqs, list):
            return
        version = self.get_view().version
        for seq in seqs[:NACK_BATCH]:
            # Only retransmit delivered events so the envelope also proves our copy of its predecessors.
            if type(seq) is not int or seq > self._vc.get(sender, 0):
                continue
            stamped = self._records.get((sender, seq))
            if stamped is not None:
                self.log.debug("retransmitting %s/%d to %s", short(sender), seq, peer.label)
                self._send(stamped, (peer,), version)

    def _send(self, stamped: _StampedEvent, peers: tuple[NodeAddr, ...], version: int) -> None:
        if not peers:
            return
        msg = make(MsgType.MCAST, self.me, version, origin=stamped.event.server,
                   vc=stamped.vc, event=stamped.event.to_dict())
        try:
            encode_datagram(msg)
        except DatagramTooLarge:
            send = self.env.send_tcp  # JSON escaping and long clocks can exceed the MTU budget.
        else:
            send = self.env.send_udp
        for peer in peers:
            send(peer, msg)

    def _sender(self, msg: dict, origin: Origin) -> NodeAddr | None:
        src = msg.get("src")
        if origin.kind in ("udp", "tcp") and isinstance(src, str) and src != self.me:
            # A current member may relay an event sent in an older view or by a departed origin.
            return self.get_view().get(src)
        return None

    @staticmethod
    def _clock(msg: dict, field: str = "vc") -> VectorClock | None:
        clock = msg.get(field)
        if isinstance(clock, dict) and all(isinstance(key, str) and type(value) is int and value >= 0
                                           for key, value in clock.items()):
            return clock
        return None
