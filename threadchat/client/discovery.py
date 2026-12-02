"""Find a server by UDP broadcast (practice 04, PDF pp. 18–21 and 24).

The client sends a broadcast from its own UDP socket and retries on timeout.
The current leader replies directly to that socket with the TCP assignment.
"""

from __future__ import annotations

import socket
import time
from dataclasses import dataclass

from threadchat.common.config import DISCOVERY_ATTEMPTS, DISCOVERY_INTERVAL, DISCOVERY_PORT, MAX_DATAGRAM
from threadchat.common.ids import NodeAddr, new_id
from threadchat.common.messages import MsgType, decode, encode_datagram, make
from threadchat.common.netinfo import local_ip, resolve_broadcast


@dataclass(frozen=True)
class DiscoveryReply:
    assigned: NodeAddr
    backups: tuple[NodeAddr, ...]


def discover(bcast: str | None = None, *, port: int = DISCOVERY_PORT) -> DiscoveryReply:
    """Broadcast one lookup UUID until its reply arrives or discovery times out."""
    ip = local_ip()
    destination = (resolve_broadcast(bcast, ip), port)
    lookup = new_id()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.bind(("0.0.0.0", 0))
        request = encode_datagram(make(MsgType.DISCOVER, lookup, reply_to=[ip, sock.getsockname()[1]]))
        for _ in range(DISCOVERY_ATTEMPTS):
            sock.sendto(request, destination)
            deadline = time.monotonic() + DISCOVERY_INTERVAL
            while (remaining := deadline - time.monotonic()) > 0:
                sock.settimeout(remaining)
                try:
                    data, _ = sock.recvfrom(MAX_DATAGRAM + 1)
                except TimeoutError:
                    break
                reply = _decode_reply(data, lookup)
                if reply is not None:
                    return reply
    raise TimeoutError("no leader answered discovery")


def _decode_reply(data: bytes, lookup: str) -> DiscoveryReply | None:
    if len(data) > MAX_DATAGRAM:
        return None
    try:
        msg = decode(data)
        if msg["type"] != MsgType.DISCOVER_REPLY or msg.get("req_id") != lookup:
            return None
        assigned = NodeAddr.from_dict(msg["assigned"])
        backups = tuple(NodeAddr.from_dict(node) for node in msg["servers"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None
    if any(not isinstance(node.ip, str) or not node.ip or not 0 < node.tcp_port < 65536
           for node in (assigned, *backups)):
        return None
    return DiscoveryReply(assigned, backups)
