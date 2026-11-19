"""Message framing for TCP.

TCP is a byte stream, so each JSON message is prefixed with its length as a
4-byte big-endian unsigned integer.
"""

from __future__ import annotations

import socket
import struct

from .config import MAX_FRAME
from .messages import ProtocolError, decode, encode

HEADER = struct.Struct("!I")


def send_msg(sock: socket.socket, msg: dict) -> None:
    """Send one framed message. Not thread-safe: callers serialise sends."""
    data = encode(msg)
    if len(data) > MAX_FRAME:
        raise ProtocolError(f"frame of {len(data)} bytes exceeds {MAX_FRAME}")
    sock.sendall(HEADER.pack(len(data)) + data)


def _recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """Read exactly n bytes. None if the peer closed before sending anything."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            if not buf:
                return None
            raise ConnectionError(f"connection closed after {len(buf)} of {n} bytes")
        buf.extend(chunk)
    return bytes(buf)


def recv_msg(sock: socket.socket) -> dict | None:
    """Receive one framed message, or None on a clean end of stream."""
    header = _recv_exact(sock, HEADER.size)
    if header is None:
        return None
    (length,) = HEADER.unpack(header)
    if length > MAX_FRAME:
        raise ProtocolError(f"announced frame of {length} bytes exceeds {MAX_FRAME}")
    body = _recv_exact(sock, length)
    if body is None:
        raise ConnectionError("connection closed between header and body")
    return decode(body)
