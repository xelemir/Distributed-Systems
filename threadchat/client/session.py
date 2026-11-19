"""The client's connection to one server.

Keeps what failover (track D) will need:
  - `pending`: requests sent but not yet answered, to resend with the same
    request id to another server (duplicates are dropped by id).
  - `last_vc`: the newest vector clock seen, sent with every request so the
    next server waits until it has caught up (session causality).
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Callable

from threadchat.common.chat import ChatEvent, ChatLog
from threadchat.common.config import CLIENT_PING_INTERVAL, CLIENT_TIMEOUT, REQUEST_TIMEOUT
from threadchat.common.ids import new_id
from threadchat.common.messages import MsgType, Op, make
from threadchat.common.transport import TcpConn
from threadchat.common.vclock import merge

log = logging.getLogger("threadchat.client")


class RequestFailed(Exception):
    """The server answered ok=false."""


class ClientSession:
    def __init__(self, username: str,
                 on_event: Callable[[ChatEvent], None] | None = None,
                 on_status: Callable[[str], None] | None = None) -> None:
        self.username = username
        self.chatlog = ChatLog()
        self.lock = threading.RLock()       # guards chatlog, last_vc, pending
        self.last_vc: dict[str, int] = {}
        self.pending: dict[str, dict] = {}  # req_id -> request message
        self.server: dict | None = None     # NodeAddr dict of the current server
        self.conn: TcpConn | None = None
        self._on_event = on_event or (lambda ev: None)
        self._on_status = on_status or (lambda text: None)
        self._waiters: dict[str, tuple[threading.Event, list]] = {}
        self._last_pong = time.monotonic()
        self._closing = False
        self._ping_thread: threading.Thread | None = None

    # --- public API (called from the CLI thread) ------------------------------------------

    def set_callbacks(self, on_event: Callable[[ChatEvent], None],
                      on_status: Callable[[str], None]) -> None:
        """on_event(event) for each new event, on_status(text) for connection problems.
        Both run on the network thread."""
        self._on_event, self._on_status = on_event, on_status

    def connect(self, addr: tuple[str, int]) -> dict:
        """Connect and log in. Returns the login data (server, events)."""
        self.conn = TcpConn.connect(addr, self._on_message, self._on_close).start()
        self._last_pong = time.monotonic()
        data = self._call(make(MsgType.LOGIN, self.username, req_id=new_id(),
                               username=self.username, vc=self.vc()))
        self.server = data.get("server")
        if self._ping_thread is None:
            self._ping_thread = threading.Thread(target=self._ping_loop, name="ping", daemon=True)
            self._ping_thread.start()
        return data

    def request(self, op: Op, **args) -> dict:
        """Send one request and wait for the answer's data. Raises RequestFailed,
        ConnectionError or TimeoutError."""
        msg = make(MsgType.REQUEST, self.username, req_id=new_id(), op=str(op),
                   args=args, vc=self.vc())
        return self._call(msg)

    def vc(self) -> dict[str, int]:
        with self.lock:
            return dict(self.last_vc)

    def close(self) -> None:
        self._closing = True
        if self.conn is not None:
            self.conn.close()

    # --- internals ----------------------------------------------------------------------------

    def _call(self, msg: dict) -> dict:
        req_id = msg["req_id"]
        done, holder = threading.Event(), []
        with self.lock:
            self._waiters[req_id] = (done, holder)
            self.pending[req_id] = msg
        try:
            if self.conn is None or not self.conn.send(msg):
                raise ConnectionError("not connected to a server")
            if not done.wait(REQUEST_TIMEOUT):
                raise TimeoutError("the server did not answer in time")
            if not holder or holder[0] is None:
                raise ConnectionError("connection lost before the answer arrived")
            response = holder[0]
            if not response.get("ok"):
                raise RequestFailed(response.get("error") or "request failed")
            return response.get("data") or {}
        finally:
            with self.lock:
                self._waiters.pop(req_id, None)

    def _on_message(self, msg: dict, conn: TcpConn) -> None:
        """Runs on the connection's reader thread."""
        kind = msg.get("type")
        with self.lock:
            self.last_vc = merge(self.last_vc, msg.get("vc") or {})
            if kind == MsgType.RESPONSE:
                req_id = msg.get("req_id")
                self.pending.pop(req_id, None)
                # History (login or /history) is applied here, on the reader
                # thread, so it is in the log before any later EVENT is applied.
                for d in (msg.get("data") or {}).get("events", []):
                    self.chatlog.apply(ChatEvent.from_dict(d))
                waiter = self._waiters.get(req_id)
                if waiter is not None:
                    waiter[1].append(msg)
                    waiter[0].set()
                return
            if kind == MsgType.EVENT:
                event = ChatEvent.from_dict(msg["event"])
                applied = self.chatlog.apply(event)
            elif kind == MsgType.PONG:
                self._last_pong = time.monotonic()
                return
            else:
                log.debug("ignoring %s from server", kind)
                return
        if applied:
            self._on_event(event)

    def _on_close(self, conn: TcpConn) -> None:
        with self.lock:
            if conn is self.conn:
                self.conn = None
            for done, holder in self._waiters.values():
                holder.append(None)
                done.set()
        if not self._closing:
            self._on_status("connection to the server was lost")

    def _ping_loop(self) -> None:
        while not self._closing:
            time.sleep(CLIENT_PING_INTERVAL)
            conn = self.conn
            if conn is None:
                continue
            if time.monotonic() - self._last_pong > CLIENT_TIMEOUT:
                self._on_status("the server stopped answering pings")
                conn.close()
                continue
            conn.send(make(MsgType.PING, self.username))
