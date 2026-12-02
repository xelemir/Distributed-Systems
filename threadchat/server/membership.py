"""Leader-maintained group view (practice 04, pp. 11–12 and 23).

ThreadChat versions each join or removal and retries it over UDP until every
member confirms installation. A join is tentative until the election finishes.
Lecture 13, pp. 6–8 and 16 motivate repairing the view before running LCR
on the surviving ring (lecture 12, pp. 5–6).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from uuid import UUID

from threadchat.common.config import VIEW_RETRY_INTERVAL
from threadchat.common.env import Env, Origin
from threadchat.common.ids import NodeAddr
from threadchat.common.messages import DatagramTooLarge, MsgType, encode_datagram, make
from threadchat.common.vclock import VectorClock, leq
from threadchat.common.view import GroupView

from .discovery import ServerDiscovery
from .election import LcrElection
from .failure_detector import FailureDetector
from .state_transfer import SnapshotTransfer


@dataclass(frozen=True)
class _Join:
    base: GroupView
    peer: NodeAddr


class Membership:
    def __init__(self, env: Env, *, enable_discovery: bool = True,
                 delivered_clock: Callable[[], VectorClock] = dict,
                 copied_clock: Callable[[], VectorClock] = dict,
                 visible_clock: Callable[[], VectorClock] = dict,
                 on_view_change: Callable[[GroupView], None] | None = None,
                 export_snapshot: Callable[[], tuple[VectorClock, list[dict]]] = lambda: ({}, []),
                 install_snapshot: Callable[[VectorClock, list[dict]], bool] = lambda vc, records: not vc and not records) -> None:
        self.env = env
        self.me = env.self_addr.uuid
        self.log = env.log.child("membership")
        self._on_view_change = on_view_change
        self._visible_clock = visible_clock
        self.view = GroupView.initial(env.self_addr)
        self.election = LcrElection(env, self._on_elected)
        self.discovery = ServerDiscovery(env, on_hello=self._on_hello) if enable_discovery else None
        self.snapshot = SnapshotTransfer(env, lambda: self.view, export_snapshot, install_snapshot,
                                         self._admit_after_snapshot, self.check_join_ready,
                                         self._awaiting_admission)
        self.detector = FailureDetector(env, self._on_unreachable, delivered_clock, copied_clock,
                                        prepared_peer=self.snapshot.prepared_peer)
        self._awaiting: dict[str, tuple[NodeAddr, dict]] = {}
        self._snapshot_target: tuple[NodeAddr, dict] | None = None
        self._join: _Join | None = None
        self._join_ack: tuple[int, NodeAddr, int] | None = None
        self._last_update: tuple[int, NodeAddr] | None = None
        if enable_discovery:
            env.on(MsgType.DISCOVER, self._on_client_discover)
            env.on(MsgType.WELCOME, self._on_view)
            env.on(MsgType.VIEW, self._on_view)
            env.on(MsgType.VIEW_ACK, self._on_ack)

    # --- lifecycle and view installation -----------------------------------------------------

    def start(self, bootstrap: bool = False) -> None:
        # Practice 04, p. 27: silence can mean a lost HELLO. Start a new group explicitly.
        if bootstrap:
            self.election.start()
        if self.discovery is not None:
            self.discovery.start(awaiting_admission=self._awaiting_admission)
        self.detector.start()

    def install_view(self, view: GroupView) -> None:
        """Install a newer shared ring before starting its election (loop thread)."""
        if view.version > self.view.version and self.election.install(view):
            for departed in set(self.view.members) - set(view.members):
                self.env.forget_peer(departed.uuid)
            self._set_view(view)

    def _set_view(self, view: GroupView) -> None:
        self.view = view
        self.detector.watch(view)
        if self._on_view_change is not None:
            self._on_view_change(view)

    def _awaiting_admission(self) -> bool:
        return self.view.version == 0 or (self._join is not None and self._join.peer.uuid == self.me)

    @property
    def serves_clients(self) -> bool:
        return self.discovery is None or not self._awaiting_admission()

    def check_join_ready(self) -> None:
        if self._join_ack is None:
            return
        version, coordinator, transfer = self._join_ack
        required = self.snapshot.required_for(coordinator.uuid, version, transfer)
        if required is None or not leq(required, self._visible_clock()):
            return
        self._join_ack = None
        self.log.info("caught up for view v%d", version)
        self._ack(coordinator, version)

    def _on_elected(self, leader: str) -> None:
        # ELECTED continues around the ring using the original view version.
        if self.view.leader != leader:
            self._join = None
            self._set_view(self.view.with_leader(leader))

    # --- leader: server admission and client assignment --------------------------------------

    def _on_hello(self, peer: NodeAddr) -> None:
        if self.view.leader != self.me or self._awaiting or self.view.contains(peer.uuid):
            return
        self.snapshot.offer(peer)

    def _admit_after_snapshot(self, peer: NodeAddr, transfer: int) -> None:
        join = _Join(self.view, peer)
        view = replace(join.base.with_member(peer), leader=None)
        self._publish_view(view, join=join, transfer=transfer)

    def _on_client_discover(self, msg: dict, origin: Origin) -> None:
        # Reachability objective (practice 04, p. 24): one listener answers, here the leader.
        if (origin.kind != "broadcast" or origin.addr is None
                or self.view.leader != self.me or self._awaiting):
            return
        lookup = msg.get("src")
        if not isinstance(lookup, str):
            return
        try:
            index = UUID(lookup).int
        except ValueError:
            return
        suspects = self.detector.suspects
        candidates = [peer for peer in self.view.members if peer.uuid not in suspects]
        # ThreadChat maps the lookup UUID to the current sorted view so retries stay consistent.
        assigned = candidates[index % len(candidates)]
        backups = [peer.to_dict() for peer in candidates if peer != assigned]
        reply = make(MsgType.DISCOVER_REPLY, self.me, self.view.version, req_id=lookup,
                     assigned=assigned.to_dict(), servers=backups)
        self.env.send_udp(origin.addr, reply)  # reply to the endpoint observed by recvfrom
        self.log.debug("assigned a client to %s", assigned.label)

    # --- failure recovery --------------------------------------------------------------------

    def _on_unreachable(self, peer: NodeAddr) -> None:
        if self._awaiting_admission() or (self._awaiting and self._join is None):
            return
        base = self._join.base if self._join is not None else self.view
        if self._removal_coordinator(base, peer.uuid) != self.me:
            return
        repaired = base.without_member(peer.uuid)
        aborted_join = None
        if self._join is not None:
            # Preserve the last elected membership, less the failed server. The
            # recovery version supersedes the tentative view even at lagging peers.
            repaired = replace(repaired, version=base.version + 2)
            aborted_join = self._join.peer.uuid
        self._publish_view(repaired, removed=peer, aborted_join=aborted_join)

    @staticmethod
    def _removal_coordinator(base: GroupView, removed: str) -> str | None:
        if removed == base.leader:
            # ThreadChat recovery: the old leader's successor repairs the ring, then LCR runs.
            successor = base.successor(removed)
            return successor.uuid if successor is not None else None
        return base.leader

    def _accept_removal(self, view: GroupView, src: str, removed: str, aborted_join: str | None) -> bool:
        if self._awaiting_admission():
            return False
        base = self._join.base if self._join is not None else self.view
        if removed != aborted_join and not base.contains(removed):
            return False
        expected = base.without_member(removed)
        if aborted_join is not None:
            if base.contains(aborted_join) or (self._join is not None and aborted_join != self._join.peer.uuid):
                return False
            expected = replace(expected, version=base.version + 2)
        return (view == expected and src == self._removal_coordinator(base, removed)
                and (removed != base.leader or self.detector.is_unreachable(removed)))

    # --- view distribution -------------------------------------------------------------------

    def _publish_view(self, view: GroupView, *, join: _Join | None = None, transfer: int | None = None,
                      removed: NodeAddr | None = None, aborted_join: str | None = None) -> None:
        update = make(MsgType.VIEW, self.me, view.version, view_state=view.to_dict())
        welcome = update
        if join is not None:
            welcome = make(MsgType.WELCOME, self.me, view.version, leader=self.me,
                           view_state=update["view_state"], transfer=transfer)
        if removed is not None:
            update["removed"] = removed.uuid
        if aborted_join is not None:
            update["aborted_join"] = aborted_join
        try:
            encode_datagram(welcome)  # WELCOME is larger when there is a newcomer
        except DatagramTooLarge as exc:
            self.log.warning("cannot distribute view v%d: %s", view.version, exc)
            return
        self._join = join
        self.install_view(view)
        self._awaiting = {addr.uuid: (addr, welcome if join is not None and addr == join.peer else update)
                          for addr in view.others(self.me)}
        self._snapshot_target = None
        if join is not None:
            # A fixed target includes updates confirmed during the snapshot transfer.
            target = make(MsgType.STATE_TARGET, self.me, view.version, transfer=transfer, vc=self._visible_clock())
            self._snapshot_target = (join.peer, target)
            self.log.info("admitting %s in view v%d", join.peer.label, view.version)
        if aborted_join is not None:
            self.log.info("canceling tentative join in view v%d", view.version)
        if removed is not None:
            self.log.info("removing %s in view v%d", removed.label, view.version)
        if self._awaiting:
            self._send_updates(view.version)
        else:
            self._finish_update()

    def _send_updates(self, version: int) -> None:
        if version != self.view.version or not self._awaiting:
            return
        self._send_pending()
        self.env.call_later(VIEW_RETRY_INTERVAL, self._send_updates, version)

    def _join_backup(self) -> NodeAddr | None:
        if self._join is None or self._join.base.leader != self.me:
            return None
        return self._join.base.successor(self.me)

    def _send_pending(self) -> None:
        # Give the old leader's successor the tentative view first. It can
        # supersede the join even if the leader crashes during dissemination.
        backup = self._join_backup()
        if backup is not None and backup.uuid in self._awaiting:
            self.env.send_udp(*self._awaiting[backup.uuid])
            return
        for peer, msg in self._awaiting.values():
            self.env.send_udp(peer, msg)
        if self._snapshot_target is not None:
            peer, msg = self._snapshot_target
            if peer.uuid in self._awaiting:
                self.env.send_tcp(peer, msg)

    def _on_ack(self, msg: dict, origin: Origin) -> None:
        src = msg.get("src")
        if origin.kind != "udp" or msg.get("view") != self.view.version or not isinstance(src, str):
            return
        if self._awaiting.pop(src, None) is None:
            return
        backup = self._join_backup()
        if not self._awaiting:
            self._finish_update()
        elif backup is not None and src == backup.uuid:
            self._send_pending()

    def _finish_update(self) -> None:
        self._snapshot_target = None
        self.log.info("all members installed view v%d", self.view.version)
        if self.view.leader is None:
            self.election.start()

    # --- receiver: install and acknowledge ---------------------------------------------------

    def _on_view(self, msg: dict, origin: Origin) -> None:
        version, src = msg.get("view"), msg.get("src")
        if origin.kind != "udp" or type(version) is not int or not isinstance(src, str):
            return
        if version == self.view.version and self._last_update is not None:
            installed_version, coordinator = self._last_update
            if version == installed_version and src == coordinator.uuid:
                if self._join_ack is None:
                    self._ack(coordinator, version)  # the previous ACK may have been lost
                return
        if version <= self.view.version:
            return
        try:
            view = GroupView.from_dict(msg["view_state"])
        except (AttributeError, KeyError, TypeError, ValueError):
            return
        coordinator = view.get(src)
        if coordinator is None or version != view.version or not view.contains(self.me):
            return
        removed, aborted_join = msg.get("removed"), msg.get("aborted_join")
        if msg["type"] == MsgType.WELCOME:
            # A newcomer learns the coordinator from WELCOME in the bootstrapped LAN group.
            transfer = msg.get("transfer")
            base = self.snapshot.base_view
            if (not self._awaiting_admission() or base is None
                    or msg.get("leader") != src or src == self.me or type(transfer) is not int
                    or not self.snapshot.accepted(src, version, transfer)
                    or view != replace(base.with_member(self.env.self_addr), leader=None)):
                return
            self._join = _Join(base, self.env.self_addr)
            self._join_ack = (version, coordinator, transfer)
        elif removed is not None:
            if (not isinstance(removed, str) or (aborted_join is not None and not isinstance(aborted_join, str))
                    or not self._accept_removal(view, src, removed, aborted_join)):
                return
            self._join = None
        else:
            if (view.leader is not None or src != self.view.leader or version != self.view.version + 1
                    or len(view) != len(self.view) + 1 or not set(self.view.members) <= set(view.members)):
                return
            added, = set(view.members) - set(self.view.members)
            self._join = _Join(self.view, added)
        self.install_view(view)
        self._last_update = (version, coordinator)
        self.log.info("installed view v%d from %s", version, coordinator.label)
        if msg["type"] == MsgType.WELCOME:
            self.check_join_ready()
        else:
            self._ack(coordinator, version)

    def _ack(self, coordinator: NodeAddr, version: int) -> None:
        self.env.send_udp(coordinator, make(MsgType.VIEW_ACK, self.me, version))
