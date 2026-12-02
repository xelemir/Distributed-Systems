"""The environment a protocol component runs in (design rule 4).

Components (discovery, election, failure detector, multicast, client handler)
never open sockets, start threads or read the clock themselves. They get an
`Env` and only use the methods below. `RealEnv` implements them with real
sockets; `threadchat.sim.simulator.SimEnv` implements them with a deterministic simulated
network, so the same component code can be tested with lost, delayed and
reordered messages and crashed nodes.

All handlers and timer callbacks run on the node's single event-loop thread.
"""

from __future__ import annotations

import queue
import threading
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from .config import DISCOVERY_PORT
from .faults import FaultInjector
from .ids import NodeAddr, new_id
from .log import NodeLogger
from .loop import EventLoop, TimerHandle
from .messages import encode_datagram
from .netinfo import local_ip, resolve_broadcast
from .transport import DiscoverySocket, TcpConn, TcpListener, UdpEndpoint

Handler = Callable[[dict, "Origin"], None]
SendFailure = Callable[[NodeAddr, dict], None]


@dataclass
class Origin:
    """Where a received message came from."""

    kind: str                       # "udp", "broadcast" or "tcp"
    addr: tuple[str, int] | None    # sender's address as seen by the socket
    conn: Any = None                # the TcpConn for "tcp", to reply on it


class Env(Protocol):
    self_addr: NodeAddr
    log: NodeLogger

    def on(self, msg_type: str, handler: Handler) -> None:
        """Call handler(msg, origin) for every received message of this type."""

    def on_conn_closed(self, callback: Callable[[Any], None]) -> None:
        """Call callback(conn) when an incoming TCP connection closes."""

    def send_udp(self, dest: NodeAddr | tuple[str, int], msg: dict) -> None:
        """Best-effort datagram (may be lost or delayed by fault injection)."""

    def broadcast(self, msg: dict) -> None:
        """Datagram to every process on the subnet's discovery port (including this one)."""

    def send_tcp(self, dest: NodeAddr, msg: dict, on_fail: SendFailure | None = None) -> None:
        """Reliable FIFO message to another server. Never blocks the loop.
        If `dest` cannot be reached, on_fail(dest, msg) runs on the loop."""

    def forget_peer(self, uuid: str) -> None:
        """Release the outgoing TCP link when a server leaves the view."""

    def call_later(self, delay: float, fn: Callable, *args) -> TimerHandle:
        """Run fn(*args) on the loop after `delay` seconds."""

    def cancel(self, handle: TimerHandle) -> None: ...

    def now(self) -> float:
        """Monotonic seconds (virtual time in the simulator)."""


class _PeerLink:
    """Outgoing TCP connection to one server with its own sender thread,
    so connecting to a slow or dead peer never blocks the event loop."""

    def __init__(self, env: RealEnv, dest: NodeAddr) -> None:
        self.env = env
        self.dest = dest
        self._queue: queue.Queue = queue.Queue()
        self._conn: TcpConn | None = None
        threading.Thread(target=self._run, name=f"link-{dest.name}", daemon=True).start()

    def enqueue(self, msg: dict, on_fail: SendFailure | None) -> None:
        self._queue.put((msg, on_fail))

    def close(self) -> None:
        self._queue.put(None)

    def _run(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                break
            msg, on_fail = item
            # One reconnect attempt: the old connection may have died since the last send.
            if not (self._send(msg) or self._send(msg)):
                self.env.log.info("TCP to %s failed (%s)", self.dest.label, msg.get("type"))
                if on_fail is not None:
                    self.env.loop.post(on_fail, self.dest, msg)
        if self._conn is not None:
            self._conn.close()

    def _send(self, msg: dict) -> bool:
        if self._conn is None or self._conn.closed:
            try:
                self._conn = TcpConn.connect(
                    self.dest.tcp_addr, self.env._on_tcp_message, lambda conn: None
                ).start()
            except OSError:
                self._conn = None
                return False
        return self._conn.send(msg)


class RealEnv:
    """Env backed by real sockets, threads and the monotonic clock."""

    def __init__(self, name: str, *, ip: str | None = None, bcast: str | None = None,
                 tcp_port: int = 0, faults: FaultInjector | None = None,
                 discovery_port: int = DISCOVERY_PORT, enable_discovery: bool = True,
                 bind_ip: str = "0.0.0.0") -> None:
        self.loop = EventLoop()
        self.faults = faults or FaultInjector()
        self.ip = ip or local_ip()
        self.udp = UdpEndpoint(self._on_udp, bind_ip)
        self.discovery = DiscoverySocket(self._on_broadcast, discovery_port) if enable_discovery else None
        self.bcast_addr = (resolve_broadcast(bcast, self.ip),
                           self.discovery.port if self.discovery else discovery_port)
        self.tcp = TcpListener(self._on_accept, bind_ip, tcp_port)
        self.self_addr = NodeAddr(new_id(), name, self.ip, self.tcp.port, self.udp.port)
        self.log = NodeLogger(self.self_addr.label)
        self._links: dict[str, _PeerLink] = {}
        self._closed_callbacks: list[Callable[[Any], None]] = []
        self._conns: set[TcpConn] = set()
        self._conns_lock = threading.Lock()

    # --- Env interface ------------------------------------------------------------

    def on(self, msg_type: str, handler: Handler) -> None:
        self.loop.on(msg_type, handler)

    def on_conn_closed(self, callback: Callable[[Any], None]) -> None:
        self._closed_callbacks.append(callback)

    def send_udp(self, dest: NodeAddr | tuple[str, int], msg: dict) -> None:
        data = encode_datagram(msg)
        if isinstance(dest, NodeAddr):
            self._send_with_faults(data, dest.udp_addr, dest.name, dest.uuid)
        else:
            addr = (dest[0], int(dest[1]))
            self._send_with_faults(data, addr, f"{addr[0]}:{addr[1]}")

    def broadcast(self, msg: dict) -> None:
        self._send_with_faults(encode_datagram(msg), self.bcast_addr, "*")

    def send_tcp(self, dest: NodeAddr, msg: dict, on_fail: SendFailure | None = None) -> None:
        link = self._links.get(dest.uuid)
        if link is None:
            link = self._links[dest.uuid] = _PeerLink(self, dest)
        link.enqueue(msg, on_fail)

    def call_later(self, delay: float, fn: Callable, *args) -> TimerHandle:
        return self.loop.call_later(delay, fn, *args)

    def cancel(self, handle: TimerHandle) -> None:
        handle.cancel()

    def now(self) -> float:
        return self.loop.now()

    def forget_peer(self, uuid: str) -> None:
        """Drop the outgoing TCP link to a server that left the view."""
        link = self._links.pop(uuid, None)
        if link is not None:
            link.close()

    # --- extras for the node itself (not part of Env) --------------------------------

    def post(self, fn: Callable, *args) -> None:
        self.loop.post(fn, *args)

    def start(self) -> None:
        """Start the socket threads (the loop itself runs via run() or start_loop_thread())."""
        self.udp.start()
        if self.discovery is not None:
            self.discovery.start()
        self.tcp.start()

    def run(self) -> None:
        self.loop.run()

    def start_loop_thread(self) -> threading.Thread:
        return self.loop.start_thread(f"loop-{self.self_addr.name}")

    def stop(self) -> None:
        self.loop.stop()
        self.tcp.close()
        self.udp.close()
        if self.discovery is not None:
            self.discovery.close()
        for link in self._links.values():
            link.close()
        with self._conns_lock:
            conns = list(self._conns)
        for conn in conns:
            conn.close()

    # --- socket callbacks (socket threads) -----------------------------------------------

    def _send_with_faults(self, data: bytes, addr: tuple[str, int], *keys: str) -> None:
        delay = self.faults.decide(*keys)
        if delay is None:
            self.log.debug("fault injection dropped a datagram to %s", keys[0])
            return
        if delay > 0:
            timer = threading.Timer(delay, self.udp.send, (data, addr))
            timer.daemon = True
            timer.start()
        else:
            self.udp.send(data, addr)

    def _on_udp(self, msg: dict, addr: tuple) -> None:
        self.loop.dispatch(msg, Origin("udp", addr))

    def _on_broadcast(self, msg: dict, addr: tuple) -> None:
        self.loop.dispatch(msg, Origin("broadcast", addr))

    def _on_tcp_message(self, msg: dict, conn: TcpConn) -> None:
        self.loop.dispatch(msg, Origin("tcp", conn.peer, conn))

    def _on_accept(self, sock) -> None:
        try:
            conn = TcpConn(sock, self._on_tcp_message, self._on_tcp_close)
        except OSError:
            sock.close()
            return
        with self._conns_lock:
            self._conns.add(conn)
        conn.start()

    def _on_tcp_close(self, conn: TcpConn) -> None:
        with self._conns_lock:
            self._conns.discard(conn)
        self.loop.post(self._fire_closed, conn)

    def _fire_closed(self, conn: TcpConn) -> None:
        for callback in self._closed_callbacks:
            callback(conn)
