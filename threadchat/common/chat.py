"""The chat data model: events and the replicated chat log.

A ChatEvent is the unit that is multicast between servers and sent to clients.
Its `id` is the client's request ID, so a request that is resent after a
failover produces the same event and every replica drops the duplicate.

ChatLog applies events in delivery order and is deterministic: replicas that
deliver the same events in a causally consistent order end up with the same
threads. Concurrent events may be delivered in a different order on different
replicas; that is allowed by the causal consistency model and does not change
the result here (threads are trees, reactions are sets, and only the author
may edit or delete, so their own operations are ordered by FIFO).

Wall-clock `ts` is shown to users but never used for ordering.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class Kind(StrEnum):
    POST = "post"        # new message in a channel
    REPLY = "reply"      # reply to `target` (a post or a reply)
    REACT = "react"      # emoji `text` on `target`
    EDIT = "edit"        # new `text` for `target`, author only
    DELETE = "delete"    # delete `target`, author only
    JOIN = "join"        # author joins `channel`
    LEAVE = "leave"      # author leaves `channel`
    ONLINE = "online"    # author logged in at `server`
    OFFLINE = "offline"  # author's session at `server` ended


# Kinds that refer to an existing message.
TARGETED = {Kind.REPLY, Kind.REACT, Kind.EDIT, Kind.DELETE}


@dataclass(frozen=True)
class ChatEvent:
    id: str
    kind: Kind
    author: str
    server: str           # uuid of the server that accepted the event
    ts: float             # wall clock, display only
    channel: str | None = None
    target: str | None = None
    text: str | None = None  # message text, or the emoji for REACT

    def to_dict(self) -> dict:
        d = {
            "id": self.id,
            "kind": str(self.kind),
            "author": self.author,
            "server": self.server,
            "ts": round(self.ts, 3),
        }
        for key in ("channel", "target", "text"):
            value = getattr(self, key)
            if value is not None:
                d[key] = value
        return d

    @classmethod
    def from_dict(cls, d: dict) -> ChatEvent:
        return cls(
            id=d["id"],
            kind=Kind(d["kind"]),
            author=d["author"],
            server=d["server"],
            ts=float(d["ts"]),
            channel=d.get("channel"),
            target=d.get("target"),
            text=d.get("text"),
        )


@dataclass
class Message:
    """Current state of one post or reply."""

    id: str
    channel: str
    author: str
    text: str | None
    ts: float
    parent: str | None = None
    depth: int = 0
    edited: bool = False
    deleted: bool = False
    reactions: dict[str, set[str]] = field(default_factory=dict)  # emoji -> users
    children: list[str] = field(default_factory=list)


class ChatLog:
    """All delivered events plus the derived state (threads, presence, channels)."""

    def __init__(self) -> None:
        self.events: list[ChatEvent] = []
        self._seen: set[str] = set()
        self.messages: dict[str, Message] = {}
        self._roots: dict[str, list[str]] = {}
        self.online: dict[str, str] = {}             # username -> server uuid
        self.channels: dict[str, set[str]] = {}      # username -> joined channels

    def __contains__(self, event_id: str) -> bool:
        return event_id in self._seen

    def __len__(self) -> int:
        return len(self.events)

    # --- validation ------------------------------------------------------------

    def check(self, ev: ChatEvent) -> str | None:
        """Why `ev` cannot be applied, or None if it is valid."""
        if ev.kind in (Kind.POST, Kind.JOIN, Kind.LEAVE) and not ev.channel:
            return "no channel given"
        if ev.kind in (Kind.POST, Kind.REPLY, Kind.EDIT) and not (ev.text or "").strip():
            return "empty message"
        if ev.kind == Kind.REACT and not (ev.text or "").strip():
            return "no reaction given"
        if ev.kind in TARGETED:
            target = self.messages.get(ev.target or "")
            if target is None:
                return f"unknown message {ev.target}"
            if target.deleted:
                return "that message was deleted"
            if ev.kind in (Kind.EDIT, Kind.DELETE) and target.author != ev.author:
                return "you can only edit or delete your own messages"
        return None

    # --- applying events ----------------------------------------------------------

    def apply(self, ev: ChatEvent) -> bool:
        """Apply one delivered event. Returns False for duplicates and invalid events.

        Invalid events are rejected the same way on every replica, because the
        check only depends on events that causally precede `ev`.
        """
        if ev.id in self._seen:
            return False
        self._seen.add(ev.id)
        if self.check(ev) is not None:
            return False
        self.events.append(ev)

        if ev.kind == Kind.POST:
            self.messages[ev.id] = Message(ev.id, ev.channel, ev.author, ev.text, ev.ts)
            self._roots.setdefault(ev.channel, []).append(ev.id)
        elif ev.kind == Kind.REPLY:
            parent = self.messages[ev.target]
            self.messages[ev.id] = Message(
                ev.id, parent.channel, ev.author, ev.text, ev.ts,
                parent=parent.id, depth=parent.depth + 1,
            )
            parent.children.append(ev.id)
        elif ev.kind == Kind.REACT:
            self.messages[ev.target].reactions.setdefault(ev.text, set()).add(ev.author)
        elif ev.kind == Kind.EDIT:
            msg = self.messages[ev.target]
            msg.text, msg.edited = ev.text, True
        elif ev.kind == Kind.DELETE:
            msg = self.messages[ev.target]
            msg.text, msg.deleted = None, True
        elif ev.kind == Kind.JOIN:
            self.channels.setdefault(ev.author, set()).add(ev.channel)
        elif ev.kind == Kind.LEAVE:
            self.channels.get(ev.author, set()).discard(ev.channel)
        elif ev.kind == Kind.ONLINE:
            self.online[ev.author] = ev.server
        elif ev.kind == Kind.OFFLINE:
            # Only end the session at the server that sent OFFLINE. After a
            # failover the user may already be online at another server.
            if self.online.get(ev.author) == ev.server:
                del self.online[ev.author]
        return True

    def remove_server(self, server_uuid: str) -> list[str]:
        """Mark every user of a crashed server offline. Returns those users."""
        gone = [u for u, s in self.online.items() if s == server_uuid]
        for user in gone:
            del self.online[user]
        return gone

    # --- queries ---------------------------------------------------------------------

    def thread(self, channel: str) -> list[Message]:
        """All messages of a channel in display order: each post followed by its replies."""
        out: list[Message] = []

        def visit(msg_id: str) -> None:
            msg = self.messages[msg_id]
            out.append(msg)
            for child in msg.children:
                visit(child)

        for root in self._roots.get(channel, []):
            visit(root)
        return out

    def channel_events(self, channel: str) -> list[ChatEvent]:
        return [ev for ev in self.events if ev.channel == channel]

    def who(self, channel: str | None = None) -> list[str]:
        """Online users, optionally only those who joined `channel`."""
        users = self.online.keys()
        if channel is not None:
            users = [u for u in users if channel in self.channels.get(u, set())]
        return sorted(users)

    def resolve(self, prefix: str) -> list[str]:
        """Message IDs starting with `prefix` (short IDs typed by the user)."""
        prefix = prefix.lower()
        return [mid for mid in self.messages if mid.startswith(prefix)]

    # --- snapshots (state transfer to a new server, history to a client) ---------

    def to_list(self) -> list[dict]:
        return [ev.to_dict() for ev in self.events]

    @classmethod
    def from_list(cls, events: list[dict]) -> ChatLog:
        log = cls()
        for d in events:
            log.apply(ChatEvent.from_dict(d))
        return log
