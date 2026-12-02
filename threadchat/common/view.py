"""The group view: which servers are in the group, and who leads.

The leader coordinates changes, and its successor repairs the ring if it fails.
Every change bumps `version`.
Members are kept sorted by UUID, which gives every server the same ring order
for the LCR election (track B) without any extra coordination.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from .ids import NodeAddr


@dataclass(frozen=True)
class GroupView:
    version: int
    members: tuple[NodeAddr, ...]
    leader: str | None = None  # uuid of the leader, None while unknown

    def __post_init__(self) -> None:
        unique = {m.uuid: m for m in self.members}
        object.__setattr__(self, "members", tuple(sorted(unique.values())))

    @classmethod
    def initial(cls, me: NodeAddr) -> GroupView:
        """The view a server has before it has found anybody."""
        return cls(version=0, members=(me,), leader=None)

    # --- queries -------------------------------------------------------------

    def __len__(self) -> int:
        return len(self.members)

    def contains(self, uuid: str) -> bool:
        return any(m.uuid == uuid for m in self.members)

    def get(self, uuid: str) -> NodeAddr | None:
        return next((m for m in self.members if m.uuid == uuid), None)

    @property
    def leader_addr(self) -> NodeAddr | None:
        return self.get(self.leader) if self.leader else None

    def others(self, uuid: str) -> tuple[NodeAddr, ...]:
        """All members except `uuid` (multicast and heartbeat targets)."""
        return tuple(m for m in self.members if m.uuid != uuid)

    def successor(self, uuid: str, skip: Iterable[str] = ()) -> NodeAddr | None:
        """Next member after `uuid` in ring order (by UUID, wrapping around).

        Members in `skip` (e.g. a successor that just failed) are jumped over.
        Returns None if no other member is left.
        """
        skipped = set(skip) | {uuid}
        ring = [m for m in self.members if m.uuid not in skipped]
        if not ring:
            return None
        after = [m for m in ring if m.uuid > uuid]
        return after[0] if after else ring[0]

    # --- changes (each returns a new view with a higher version) ---------------

    def with_member(self, addr: NodeAddr) -> GroupView:
        others = [m for m in self.members if m.uuid != addr.uuid]
        return GroupView(self.version + 1, (*others, addr), self.leader)

    def without_member(self, uuid: str) -> GroupView:
        leader = None if self.leader == uuid else self.leader
        return GroupView(self.version + 1, self.others(uuid), leader)

    def with_leader(self, uuid: str | None) -> GroupView:
        return GroupView(self.version + 1, self.members, uuid)

    # --- wire format ---------------------------------------------------------------

    def to_dict(self) -> dict:
        return {
            "version": self.version,
            "members": [m.to_dict() for m in self.members],
            "leader": self.leader,
        }

    @classmethod
    def from_dict(cls, d: dict) -> GroupView:
        return cls(
            version=int(d["version"]),
            members=tuple(NodeAddr.from_dict(m) for m in d["members"]),
            leader=d.get("leader"),
        )
