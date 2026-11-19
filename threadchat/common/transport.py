"""Sockets. Thin adapters: each reader thread decodes messages and hands them on.

Design rule 2: every server has two UDP sockets.
  - DiscoverySocket: bound to the shared DISCOVERY_PORT with SO_REUSEADDR and
    SO_REUSEPORT, so every process on a laptop receives every broadcast. It
    only receives.
  - UdpEndpoint: bound to a port the OS picks. Used for all unicast traffic
    and for *sending* broadcasts, so replies reach this socket. (With
    SO_REUSEPORT a unicast datagram to the shared port would reach only one
    of the processes.)
"""

from __future__ import annotations

import logging
import socket
import threading
from typing import Callable

from .config import DISCOVERY_PORT, TCP_CONNECT_TIMEOUT
from .framing import recv_msg, send_msg
from .messages import ProtocolError, decode

log = logging.getLogger("threadchat.transport")

DatagramCallback = Callable[[dict, tuple], None]


def _start(target: Callable, name: str) -> threading.Thread:
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


class _UdpReceiver:
    def __init__(self, sock: socket.socket, on_datagram: DatagramCallback, name: str) -> None:
        self.sock = sock
        self._on_datagram = on_datagram
        self._name = name
        self._closed = False

    @property
    def port(self) -> int:
        return self.sock.getsockname()[1]

    def start(self) -> None:
        _start(self._read_loop, self._name)

    def _read_loop(self) -> None:
        while not self._closed:
            try:
                data, addr = self.sock.recvfrom(65535)
            except OSError:
                break
            try:
                msg = decode(data)
            except ProtocolError as exc:
                log.warning("ignoring bad datagram from %s: %s", addr, exc)
                continue
            self._on_datagram(msg, addr)

    def close(self) -> None:
        self._closed = True
        try:
            self.sock.close()
        except OSError:
            pass


class UdpEndpoint(_UdpReceiver):
    """The per-node unicast UDP socket (OS-chosen port)."""

    def __init__(self, on_datagram: DatagramCallback, bind_ip: str = "0.0.0.0", port: int = 0) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind((bind_ip, port))
        super().__init__(sock, on_datagram, "udp-unicast")

    def send(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            self.sock.sendto(data, addr)
        except OSError as exc:  # e.g. network unreachable; UDP is best effort anyway
            log.warning("UDP send to %s failed: %s", addr, exc)


class DiscoverySocket(_UdpReceiver):
    """Receives broadcasts on the shared discovery port."""

    def __init__(self, on_datagram: DatagramCallback, port: int = DISCOVERY_PORT) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("", port))
        super().__init__(sock, on_datagram, "udp-discovery")


class TcpConn:
    """One TCP connection carrying framed JSON messages in both directions."""

    def __init__(self, sock: socket.socket,
                 on_message: Callable[[dict, TcpConn], None],
                 on_close: Callable[[TcpConn], None]) -> None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = sock
        self.peer: tuple[str, int] = sock.getpeername()
        self._on_message = on_message
        self._on_close = on_close
        self._send_lock = threading.Lock()
        self._close_lock = threading.Lock()
        self.closed = False
        self.meta: dict = {}  # free slot for the owner, e.g. the session

    @classmethod
    def connect(cls, addr: tuple[str, int],
                on_message: Callable[[dict, TcpConn], None],
                on_close: Callable[[TcpConn], None],
                timeout: float = TCP_CONNECT_TIMEOUT) -> TcpConn:
        sock = socket.create_connection(addr, timeout=timeout)
        sock.settimeout(None)
        return cls(sock, on_message, on_close)

    def start(self) -> TcpConn:
        _start(self._read_loop, f"tcp-{self.peer[0]}:{self.peer[1]}")
        return self

    def send(self, msg: dict) -> bool:
        """Send one message. False (and the connection is closed) on failure."""
        if self.closed:
            return False
        try:
            with self._send_lock:
                send_msg(self.sock, msg)
            return True
        except (OSError, ProtocolError) as exc:
            log.info("send to %s failed: %s", self.peer, exc)
            self.close()
            return False

    def _read_loop(self) -> None:
        try:
            while True:
                msg = recv_msg(self.sock)
                if msg is None:
                    break
                self._on_message(msg, self)
        except (OSError, ConnectionError, ProtocolError) as exc:
            if not self.closed:
                log.info("connection to %s lost: %s", self.peer, exc)
        finally:
            self.close()

    def close(self) -> None:
        with self._close_lock:
            if self.closed:
                return
            self.closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()
        self._on_close(self)

    def __repr__(self) -> str:
        return f"TcpConn({self.peer[0]}:{self.peer[1]})"


class TcpListener:
    """Accepts TCP connections from clients and from other servers."""

    def __init__(self, on_accept: Callable[[socket.socket], None],
                 bind_ip: str = "0.0.0.0", port: int = 0) -> None:
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((bind_ip, port))
        self.sock.listen()
        self._on_accept = on_accept
        self._closed = False

    @property
    def port(self) -> int:
        return self.sock.getsockname()[1]

    def start(self) -> None:
        _start(self._accept_loop, "tcp-accept")

    def _accept_loop(self) -> None:
        while not self._closed:
            try:
                conn, _ = self.sock.accept()
            except OSError:
                break
            self._on_accept(conn)

    def close(self) -> None:
        self._closed = True
        try:
            self.sock.shutdown(socket.SHUT_RDWR)  # unblocks accept() on Linux
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
