"""Transfer a fixed causal prefix before admitting a server (lecture 13, pp. 8, 28).

ThreadChat streams its retained envelopes over framed TCP. The old group
keeps running until the newcomer confirms installation with STATE_READY.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from itertools import count

from threadchat.common.config import DISCOVERY_ATTEMPTS, MAX_FRAME, SNAPSHOT_CHUNK_BYTES, SNAPSHOT_RETRY_INTERVAL
from threadchat.common.env import Env, Origin
from threadchat.common.ids import NodeAddr
from threadchat.common.messages import MsgType, encode, make
from threadchat.common.vclock import VectorClock
from threadchat.common.view import GroupView


@dataclass
class _Outgoing:
    peer: NodeAddr
    version: int
    transfer: int
    frames: list[dict]


@dataclass
class _Incoming:
    coordinator: NodeAddr
    base: GroupView
    transfer: int
    next_part: int = 1
    records: list[dict] = field(default_factory=list)
    complete: bool = False
    required: VectorClock | None = None


class SnapshotTransfer:
    def __init__(self, env: Env, get_view: Callable[[], GroupView],
                 export: Callable[[], tuple[VectorClock, list[dict]]],
                 install: Callable[[VectorClock, list[dict]], bool],
                 admit: Callable[[NodeAddr, int], None], on_target: Callable[[], None],
                 awaiting_admission: Callable[[], bool]) -> None:
        self.env = env
        self.me = env.self_addr.uuid
        self.log = env.log.child("snapshot")
        self._view = get_view
        self._export = export
        self._install = install
        self._admit = admit
        self._on_target = on_target
        self._awaiting_admission = awaiting_admission
        self._transfers = count(1)
        self._outgoing: _Outgoing | None = None
        self._incoming: _Incoming | None = None
        env.on(MsgType.STATE_SNAPSHOT, self._on_frame)
        env.on(MsgType.STATE_READY, self._on_ready)
        env.on(MsgType.STATE_TARGET, self._receive_target)

    def offer(self, peer: NodeAddr) -> None:
        view = self._view()
        if self._outgoing is not None and self._outgoing.version == view.version:
            return  # one admission at a time
        transfer = next(self._transfers)
        vc, records = self._export()
        frames = self._frames(peer, view, transfer, vc, records)
        if any(len(encode(frame)) > MAX_FRAME for frame in frames):
            self.log.warning("snapshot for %s has a record too large for TCP framing", peer.label)
            return
        outgoing = self._outgoing = _Outgoing(peer, view.version, transfer, frames)
        self.log.info("sending %d snapshot records to %s", len(records), peer.label)
        self._send(outgoing, DISCOVERY_ATTEMPTS)

    def accepted(self, coordinator: str, version: int, transfer: int) -> bool:
        incoming = self._incoming
        return (incoming is not None and incoming.complete and incoming.coordinator.uuid == coordinator
                and incoming.base.version + 1 == version and incoming.transfer == transfer)

    @property
    def base_view(self) -> GroupView | None:
        return self._incoming.base if self._incoming is not None and self._incoming.complete else None

    def prepared_peer(self, uuid: str) -> NodeAddr | None:
        base = self.base_view
        return base.get(uuid) if base is not None and self._awaiting_admission() else None

    def required_for(self, coordinator: str, version: int, transfer: int) -> VectorClock | None:
        incoming = self._incoming
        if incoming is not None and self.accepted(coordinator, version, transfer):
            return incoming.required
        return None

    def _receive_target(self, msg: dict, origin: Origin) -> None:
        src, version, transfer, vc = (msg.get(field) for field in ("src", "view", "transfer", "vc"))
        if (origin.kind != "tcp" or self._incoming is None or self._incoming.required is not None
                or not self.accepted(src, version, transfer) or not isinstance(vc, dict)
                or any(not isinstance(key, str) or type(seq) is not int or seq < 0 for key, seq in vc.items())):
            return
        self._incoming.required = vc
        self._on_target()

    # --- fixed snapshot frames ---------------------------------------------------------------

    def _frames(self, peer: NodeAddr, view: GroupView, transfer: int,
                vc: VectorClock, records: list[dict]) -> list[dict]:
        base = make(MsgType.STATE_SNAPSHOT, self.me, view.version, target=peer.uuid, transfer=transfer)
        frames = [dict(base, part=0, view_state=view.to_dict())]
        chunk: list[dict] = []
        size = 0
        for record in records:
            record_size = len(encode(record)) + 1  # include room for the JSON comma
            if chunk and size + record_size > SNAPSHOT_CHUNK_BYTES:
                frames.append(dict(base, part=len(frames), records=chunk))
                chunk, size = [], 0
            chunk.append(record)
            size += record_size
        if chunk:
            frames.append(dict(base, part=len(frames), records=chunk))
        frames.append(dict(base, part=len(frames), vc=vc))
        return frames

    def _send(self, outgoing: _Outgoing, remaining: int) -> None:
        if outgoing is not self._outgoing:
            return
        if outgoing.version != self._view().version or not remaining:
            self._outgoing = None
            return
        for frame in outgoing.frames:
            self.env.send_tcp(outgoing.peer, frame)
        self.env.call_later(SNAPSHOT_RETRY_INTERVAL, self._send, outgoing, remaining - 1)

    # --- receive and install atomically -------------------------------------------------------

    def _on_frame(self, msg: dict, origin: Origin) -> None:
        part, version, transfer = msg.get("part"), msg.get("view"), msg.get("transfer")
        if (origin.kind != "tcp" or not self._awaiting_admission() or msg.get("target") != self.me
                or type(part) is not int or type(version) is not int or type(transfer) is not int):
            return
        if part == 0:
            self._begin(msg, version, transfer)
            return
        incoming = self._incoming
        if (incoming is None or (msg.get("src"), version, transfer)
                != (incoming.coordinator.uuid, incoming.base.version, incoming.transfer) or part != incoming.next_part):
            return
        if "vc" in msg:
            if incoming.complete or self._install(msg["vc"], incoming.records):
                incoming.complete = True
                incoming.records.clear()
                ready = make(MsgType.STATE_READY, self.me, version, transfer=transfer)
                self.env.send_tcp(incoming.coordinator, ready)
        elif isinstance(msg.get("records"), list):
            incoming.records.extend(msg["records"])
            incoming.next_part += 1

    def _begin(self, msg: dict, version: int, transfer: int) -> None:
        try:
            view = GroupView.from_dict(msg["view_state"])
        except (AttributeError, KeyError, TypeError, ValueError):
            return
        coordinator = view.leader_addr
        if (coordinator is None or coordinator.uuid != msg.get("src") or version != view.version
                or version <= 0 or version < self._view().version or view.contains(self.me)):
            return
        old = self._incoming
        if old is not None and (version, transfer) <= (old.base.version, old.transfer):
            return  # a retry can resume missing TCP parts without resetting the buffer
        self._incoming = _Incoming(coordinator, view, transfer)

    def _on_ready(self, msg: dict, origin: Origin) -> None:
        outgoing = self._outgoing
        if (outgoing is None or origin.kind != "tcp" or msg.get("src") != outgoing.peer.uuid
                or msg.get("view") != outgoing.version or self._view().version != outgoing.version
                or msg.get("transfer") != outgoing.transfer):
            return
        self._outgoing = None
        self._admit(outgoing.peer, outgoing.transfer)
