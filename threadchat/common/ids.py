"""Node and message identifiers.

A node is identified by its UUID, never by its IP alone: several nodes run on
the same laptop and share one IP. The UUID also gives the total order that the
LCR election ring needs (lecture 12: no election in anonymous rings).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field


def new_id() -> str:
    """A fresh random ID as 32 hex characters (compact enough for datagrams)."""
    return uuid.uuid4().hex


def short(ident: str | None, n: int = 4) -> str:
    """Short prefix of an ID for logs and display."""
    return (ident or "?")[:n]


@dataclass(frozen=True, order=True)
class NodeAddr:
    """Who a server is and where to reach it.

    Equality, hashing and ordering use only the UUID. The ports are picked by
    the OS at startup (bind to port 0), so they are announced in messages.
    """

    uuid: str
    name: str = field(compare=False)
    ip: str = field(compare=False)
    tcp_port: int = field(compare=False)
    udp_port: int = field(compare=False)

    @property
    def tcp_addr(self) -> tuple[str, int]:
        return (self.ip, self.tcp_port)

    @property
    def udp_addr(self) -> tuple[str, int]:
        return (self.ip, self.udp_port)

    @property
    def label(self) -> str:
        """Human-readable label for logs, e.g. 'S1 a3f2'."""
        return f"{self.name} {short(self.uuid)}"

    def to_dict(self) -> dict:
        return {
            "uuid": self.uuid,
            "name": self.name,
            "ip": self.ip,
            "tcp": self.tcp_port,
            "udp": self.udp_port,
        }

    @classmethod
    def from_dict(cls, d: dict) -> NodeAddr:
        return cls(d["uuid"], d["name"], d["ip"], int(d["tcp"]), int(d["udp"]))
