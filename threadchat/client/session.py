"""Client connection, liveness and failover.

The last observed vector serves as `prev` at the next replica. Open writes
keep their original request IDs across connections (lecture 13, pp. 22, 26–27).
The TCP reader collects replies while one worker handles pings and reconnects.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass

from threadchat.common.chat import ChatEvent, ChatLog
from threadchat.common.config import CLIENT_PING_INTERVAL, CLIENT_TIMEOUT, REQUEST_TIMEOUT
from threadchat.common.ids import new_id
from threadchat.common.messages import MsgType, Op, make
from threadchat.common.transport import TcpConn
from threadchat.common.vclock import merge

from .discovery import DiscoveryReply

log = logging.getLogger("threadchat.client")
Address = tuple[str, int]


class RequestFailed(Exception):
    """The server answered ok=false."""


class _LoginTimeout(TimeoutError):
    """The server did not complete login at the session's causal frontier."""


@dataclass
class _Reply:
    message: dict | None = None


class ClientSession:
    def __init__(self, username: str,
                 on_event: Callable[[ChatEvent], None] | None = None,
                 on_status: Callable[[str], None] | None = None, *,
                 discover: Callable[[], DiscoveryReply] | None = None) -> None:
        self.username = username
        self.chatlog = ChatLog()
        self.lock = threading.RLock()
        self._changed = threading.Condition(self.lock)
        self.last_vc: dict[str, int] = {}
        self.pending: dict[str, dict] = {}  # unanswered writes in submission order
        self.server: dict | None = None
        self.conn: TcpConn | None = None
        self._on_event = on_event or (lambda ev: None)
        self._on_status = on_status or (lambda text: None)
        self._discover = discover
        self._backups: tuple[Address, ...] = ()
        self._last_address: Address | None = None
        self._waiters: dict[str, _Reply] = {}
        self._last_pong = time.monotonic()
        self._ready = False
        self._closing = False
        self._worker: threading.Thread | None = None

    # --- public API (called from the CLI thread) ----------------------------------------------

    def set_callbacks(self, on_event: Callable[[ChatEvent], None],
                      on_status: Callable[[str], None]) -> None:
        self._on_event, self._on_status = on_event, on_status

    def connect(self, addr: Address, *, backups: tuple[Address, ...] = ()) -> dict:
        """Log in and start keeping this session connected."""
        with self.lock:
            if self._worker is not None:
                raise ConnectionError("this session already manages a connection")
        conn, data = self._login(addr)
        self._backups = backups
        self._set_ready(conn, addr, data)
        self._worker = threading.Thread(target=self._monitor, name="client-session", daemon=True)
        self._worker.start()
        return data

    def request(self, op: Op, **args) -> dict:
        """Send a request and wait for the answer's data."""
        msg = make(MsgType.REQUEST, self.username, req_id=new_id(), op=str(op), args=args, vc=self.vc())
        return self._call(msg)

    def vc(self) -> dict[str, int]:
        with self.lock:
            return dict(self.last_vc)

    def close(self) -> None:
        with self._changed:
            self._closing = True
            conn = self.conn
            self._changed.notify_all()
        if conn is not None:
            conn.close()

    # --- request/reply -----------------------------------------------------------------------

    def _call(self, msg: dict) -> dict:
        req_id = msg["req_id"]
        write = msg["type"] == MsgType.REQUEST and msg.get("op") not in (Op.HISTORY, Op.WHO)
        waiter = _Reply()
        with self._changed:
            if self._worker is not None:
                self._changed.wait_for(lambda: self._ready or self._closing, REQUEST_TIMEOUT)
            conn = self.conn
            if self._closing or self._worker is None:
                raise ConnectionError("session is not connected")
            if not self._ready or conn is None:
                raise ConnectionError("session is still reconnecting")
            self._waiters[req_id] = waiter
            if write:
                self.pending[req_id] = msg
        try:
            reply = self._exchange(conn, msg, waiter, follow_session=write)
            return self._response_data(reply)
        finally:
            with self.lock:
                if req_id not in self.pending:
                    self._waiters.pop(req_id, None)

    def _exchange(self, conn: TcpConn, msg: dict, waiter: _Reply, *, follow_session: bool = False) -> dict:
        if not conn.send(msg) and not follow_session:
            raise ConnectionError("connection was lost before sending the request")
        with self._changed:
            self._changed.wait_for(
                lambda: waiter.message is not None or self._closing
                or (not follow_session and self.conn is not conn),
                REQUEST_TIMEOUT,
            )
            if waiter.message is not None:
                return waiter.message
            if self._closing or (not follow_session and self.conn is not conn):
                raise ConnectionError("connection was lost before the answer arrived")
            if follow_session:
                raise TimeoutError("no answer in time; the write may still be replayed after reconnect")
            raise TimeoutError("the server did not answer in time")

    @staticmethod
    def _response_data(reply: dict) -> dict:
        if not reply.get("ok"):
            raise RequestFailed(reply.get("error") or "request failed")
        return reply.get("data") or {}

    def _on_message(self, msg: dict, conn: TcpConn) -> None:
        kind = msg.get("type")
        with self._changed:
            if self._closing or conn is not self.conn:
                return  # late callbacks from the old connection cannot change the session
            if kind == MsgType.RESPONSE:
                req_id = msg.get("req_id")
                waiter = self._waiters.pop(req_id, None)
                if waiter is None:
                    return
                self.pending.pop(req_id, None)
                self.last_vc = merge(self.last_vc, msg.get("vc") or {})
                # Apply login history before the reader processes later live events.
                for event in (msg.get("data") or {}).get("events", []):
                    self.chatlog.apply(ChatEvent.from_dict(event))
                waiter.message = msg
                self._changed.notify_all()
                return
            if kind == MsgType.PONG:
                self._last_pong = time.monotonic()
                return
            if kind != MsgType.EVENT:
                log.debug("ignoring %s from server", kind)
                return
            self.last_vc = merge(self.last_vc, msg.get("vc") or {})
            event = ChatEvent.from_dict(msg["event"])
            applied = self.chatlog.apply(event)
        if applied:
            self._on_event(event)

    # --- connection lifecycle ----------------------------------------------------------------

    def _login(self, addr: Address) -> tuple[TcpConn, dict]:
        conn = TcpConn.connect(addr, self._on_message, self._on_close)
        with self._changed:
            if self._closing or self.conn is not None:
                conn.close()
                raise ConnectionError("cannot replace an active or closed session")
            self.conn = conn
            self._last_pong = time.monotonic()
            req_id = new_id()
            waiter = self._waiters[req_id] = _Reply()
            login = make(MsgType.LOGIN, self.username, req_id=req_id, username=self.username, vc=self.vc())
        conn.start()
        try:
            return conn, self._response_data(self._exchange(conn, login, waiter))
        except (OSError, RequestFailed) as exc:
            conn.close()
            if isinstance(exc, TimeoutError):
                raise _LoginTimeout(
                    "login timed out waiting for the replica to match the session's chat state"
                ) from exc
            raise
        finally:
            with self.lock:
                self._waiters.pop(req_id, None)

    def _set_ready(self, conn: TcpConn, addr: Address, data: dict) -> None:
        with self._changed:
            if self._closing or conn is not self.conn:
                raise ConnectionError("connection was lost while resuming the session")
            self.server = data.get("server")
            self._last_address = addr
            self._last_pong = time.monotonic()
            self._ready = True
            self._changed.notify_all()

    def _on_close(self, conn: TcpConn) -> None:
        with self._changed:
            if conn is self.conn:
                self.conn = None
                self._ready = False
                self._changed.notify_all()

    def _monitor(self) -> None:
        while True:
            with self._changed:
                if self._closing:
                    return
                conn = self.conn
                if conn is not None:
                    if self._changed.wait_for(lambda: self._closing or conn is not self.conn,
                                              CLIENT_PING_INTERVAL):
                        continue
                    timed_out = time.monotonic() - self._last_pong > CLIENT_TIMEOUT
            if conn is None:
                self._reconnect()
            elif timed_out:
                self._on_status("the server stopped answering pings")
                conn.close()
            else:
                conn.send(make(MsgType.PING, self.username))

    # --- failover and replay (lecture 13, PDF pp. 22 and 26–27) ---------------------------------

    def _candidates(self) -> Iterator[Address]:
        yield from (addr for addr in self._backups if addr != self._last_address)
        if self._discover is not None and not self._closing:
            try:
                reply = self._discover()
            except OSError as exc:
                log.debug("rediscovery failed: %s", exc)
            else:
                self._backups = (reply.assigned.tcp_addr, *(peer.tcp_addr for peer in reply.backups))
                yield from self._backups
        if self._last_address is not None:
            yield self._last_address

    def _reconnect(self) -> None:
        self._on_status("connection to the server was lost; reconnecting")
        last_status = None
        while not self._closing:
            tried = set()
            problem: Exception | None = None
            for addr in self._candidates():
                if self._closing:
                    return
                if addr in tried:
                    continue
                tried.add(addr)
                conn = None
                try:
                    conn, data = self._login(addr)
                    self._replay(conn)
                    self._set_ready(conn, addr, data)
                except (OSError, RequestFailed) as exc:
                    if conn is not None:
                        conn.close()
                    if isinstance(exc, _LoginTimeout) or (problem is None and isinstance(exc, RequestFailed)):
                        problem = exc
                    log.debug("could not resume at %s:%d: %s", *addr, exc)
                    continue
                self._on_status(f"reconnected to {(self.server or {}).get('name', addr[0])}")
                return
            reason = str(problem) if problem is not None else "no server could resume the session"
            if not self._closing and reason != last_status:
                self._on_status(f"could not resume the session: {reason}; retrying")
                last_status = reason
            with self._changed:
                self._changed.wait_for(lambda: self._closing, CLIENT_PING_INTERVAL)

    def _replay(self, conn: TcpConn) -> None:
        with self.lock:
            writes = [(msg, self._waiters[req_id]) for req_id, msg in self.pending.items()]
        for msg, waiter in writes:
            # The original request and `prev` travel again with the same request ID.
            reply = self._exchange(conn, msg, waiter)
            if not reply.get("ok"):
                self._on_status(f"replayed write failed: {reply.get('error') or 'request failed'}")
