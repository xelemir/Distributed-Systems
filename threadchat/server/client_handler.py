"""Client sessions on one server.

Every request becomes a ChatEvent whose id is the client's request id
(design rule 5), so a request resent after a failover is recognised as a
duplicate on every replica.

Session causality: each request carries the last vector clock the client has
seen. A request is held until this server has delivered at least that much,
so a client that failed over never sees "older" state than before
(gossip front-end `prev` timestamp, lecture 13).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Callable

from threadchat.common.chat import ChatEvent, ChatLog, Kind
from threadchat.common.config import CLIENT_PING_INTERVAL, CLIENT_TIMEOUT
from threadchat.common.env import Env, Origin
from threadchat.common.ids import new_id
from threadchat.common.messages import MsgType, Op, make
from threadchat.common.vclock import leq

from .replicator import Replicator

MAX_USERNAME = 20
# Keeps one event, plus envelope and vector clock, inside a single datagram for multicast.
MAX_TEXT_BYTES = 600

_KIND_OF_OP = {
    Op.POST: Kind.POST,
    Op.REPLY: Kind.REPLY,
    Op.REACT: Kind.REACT,
    Op.EDIT: Kind.EDIT,
    Op.DELETE: Kind.DELETE,
    Op.JOIN: Kind.JOIN,
    Op.LEAVE: Kind.LEAVE,
}


class RequestError(Exception):
    """A request that is answered with ok=false."""


@dataclass
class Session:
    conn: Any
    username: str
    last_seen: float


class ClientHandler:
    def __init__(self, env: Env, chatlog: ChatLog, replicator: Replicator) -> None:
        self.env = env
        self.chatlog = chatlog
        self.replicator = replicator
        self.me = env.self_addr.uuid
        self.log = env.log.child("clients")
        self.sessions: dict[Any, Session] = {}
        self._parked: list[tuple[Any, dict, Callable]] = []

        env.on(MsgType.LOGIN, self._on_login)
        env.on(MsgType.REQUEST, self._on_request)
        env.on(MsgType.PING, self._on_ping)
        env.on_conn_closed(self._on_closed)
        env.call_later(CLIENT_PING_INTERVAL, self._check_timeouts)

    # --- called by the node ------------------------------------------------------------

    def push(self, event: ChatEvent) -> None:
        """Send a newly delivered event to every logged-in client of this server."""
        msg = make(MsgType.EVENT, self.me, event=event.to_dict(), vc=self.replicator.vc)
        for session in list(self.sessions.values()):
            session.conn.send(msg)

    def retry_parked(self) -> None:
        """Run held requests whose vector clock this server has now caught up with."""
        if not self._parked:
            return
        vc = self.replicator.vc
        ready = [p for p in self._parked if leq(p[1].get("vc") or {}, vc)]
        self._parked = [p for p in self._parked if p not in ready]
        for conn, msg, handler in ready:
            if not conn.closed:
                handler(conn, msg)

    def drop_server_users(self, server_uuid: str) -> list[str]:
        """Called when a server leaves the view (track B): its users go offline."""
        return self.chatlog.remove_server(server_uuid)

    # --- message handlers -----------------------------------------------------------------

    def _when_caught_up(self, conn: Any, msg: dict, handler: Callable) -> None:
        if leq(msg.get("vc") or {}, self.replicator.vc):
            handler(conn, msg)
        else:
            self.log.info("holding %s until caught up with the client's clock", msg["type"])
            self._parked.append((conn, msg, handler))

    def _on_login(self, msg: dict, origin: Origin) -> None:
        self._when_caught_up(origin.conn, msg, self._login)

    def _login(self, conn: Any, msg: dict) -> None:
        req_id = msg.get("req_id")
        username = str(msg.get("username") or "").strip()
        if not username or " " in username or len(username) > MAX_USERNAME:
            self._reply(conn, req_id, error=f"username must be 1-{MAX_USERNAME} characters without spaces")
            return
        if any(s.username == username for s in self.sessions.values()):
            self._reply(conn, req_id, error="username already in use on this server")
            return
        # Reply with the full history first, then register the session, so the
        # client sees every later event exactly once (all on the loop thread).
        self._reply(conn, req_id, data={"server": self.env.self_addr.to_dict(),
                                        "events": self.chatlog.to_list()})
        self.sessions[conn] = Session(conn, username, self.env.now())
        self.log.info("%s logged in from %s:%s", username, *(conn.peer or ("?", "?")))
        self._submit(ChatEvent(new_id(), Kind.ONLINE, username, self.me, time.time()))

    def _on_request(self, msg: dict, origin: Origin) -> None:
        session = self.sessions.get(origin.conn)
        if session is None:
            self._reply(origin.conn, msg.get("req_id"), error="log in first")
            return
        session.last_seen = self.env.now()
        self._when_caught_up(origin.conn, msg, self._request)

    def _request(self, conn: Any, msg: dict) -> None:
        session = self.sessions.get(conn)
        if session is None:
            return
        req_id = msg.get("req_id")
        try:
            op = Op(msg.get("op"))
            args = msg.get("args") or {}
            if op == Op.HISTORY:
                channel = self._channel(args)
                events = [e.to_dict() for e in self.chatlog.channel_events(channel)]
                self._reply(conn, req_id, data={"events": events})
                return
            if op == Op.WHO:
                channel = args.get("channel")
                self._reply(conn, req_id, data={"users": self.chatlog.who(channel)})
                return
            if req_id in self.chatlog:  # resent after a failover: already done
                self._reply(conn, req_id, data={"id": req_id, "duplicate": True})
                return
            event = self._event_for(op, args, session, req_id)
        except (ValueError, RequestError) as exc:
            self._reply(conn, req_id, error=str(exc))
            return
        problem = self.chatlog.check(event)
        if problem:
            self._reply(conn, req_id, error=problem)
            return
        self._submit(event)
        self._reply(conn, req_id, data={"id": event.id})

    def _on_ping(self, msg: dict, origin: Origin) -> None:
        session = self.sessions.get(origin.conn)
        if session is not None:
            session.last_seen = self.env.now()
        origin.conn.send(make(MsgType.PONG, self.me))

    def _on_closed(self, conn: Any) -> None:
        self._parked = [p for p in self._parked if p[0] is not conn]
        session = self.sessions.pop(conn, None)
        if session is not None:
            self.log.info("%s disconnected", session.username)
            self._submit(ChatEvent(new_id(), Kind.OFFLINE, session.username, self.me, time.time()))

    def _check_timeouts(self) -> None:
        """A client that stops pinging (e.g. its laptop died) is removed."""
        now = self.env.now()
        for session in list(self.sessions.values()):
            if now - session.last_seen > CLIENT_TIMEOUT:
                self.log.info("%s timed out", session.username)
                session.conn.close()  # triggers _on_closed -> OFFLINE event
        self.env.call_later(CLIENT_PING_INTERVAL, self._check_timeouts)

    # --- helpers ------------------------------------------------------------------------------

    def _submit(self, event: ChatEvent) -> None:
        self.replicator.submit(event)

    def _reply(self, conn: Any, req_id: str | None, *, error: str | None = None,
               data: dict | None = None) -> None:
        conn.send(make(MsgType.RESPONSE, self.me, req_id=req_id, ok=error is None,
                       error=error, data=data, vc=self.replicator.vc))

    @staticmethod
    def _channel(args: dict) -> str:
        channel = str(args.get("channel") or "").strip().lstrip("#")
        if not channel or " " in channel:
            raise RequestError("a channel name without spaces is required")
        return channel

    def _event_for(self, op: Op, args: dict, session: Session, req_id: str) -> ChatEvent:
        if not req_id:
            raise RequestError("missing request id")
        kind = _KIND_OF_OP[op]
        channel = target = text = None
        if op in (Op.POST, Op.JOIN, Op.LEAVE):
            channel = self._channel(args)
        if op == Op.POST and channel not in self.chatlog.channels.get(session.username, set()):
            raise RequestError(f"join #{channel} first")
        if op in (Op.REPLY, Op.REACT, Op.EDIT, Op.DELETE):
            target = str(args.get("target") or "")
            message = self.chatlog.messages.get(target)
            if message is None:
                raise RequestError(f"unknown message {target[:6]}")
            channel = message.channel
        if op in (Op.POST, Op.REPLY, Op.EDIT):
            text = str(args.get("text") or "").strip()
            if len(text.encode("utf-8")) > MAX_TEXT_BYTES:
                raise RequestError(f"message too long (max {MAX_TEXT_BYTES} bytes)")
        if op == Op.REACT:
            text = str(args.get("emoji") or "").strip()[:16]
        return ChatEvent(req_id, kind, session.username, self.me, time.time(),
                         channel=channel, target=target, text=text)
