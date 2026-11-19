"""Every protocol message in the system, in one catalogue.

All messages are JSON objects with a common envelope:

    {"type": <MsgType>, "src": <sender uuid or username>, "view": <view version or null>, ...fields}

Datagrams (UDP) must stay at or below MAX_DATAGRAM bytes; `encode_datagram`
refuses larger ones. TCP messages are framed by `framing.py`.

Catalogue (owner track in brackets; fields after the envelope):

UDP broadcast to DISCOVERY_PORT
    HELLO           node                      [A] a new server announces itself
    DISCOVER        reply_to                  [A] a client looks for a server; reply_to = [ip, udp_port]

UDP unicast (server unicast socket)
    WELCOME         leader, view_state        [A] leader -> new server: you are admitted
                    (`view` is the envelope's version number; full views travel as `view_state`)
    DISCOVER_REPLY  assigned, servers         [A] leader -> client: connect to `assigned`, `servers` as backup
    VIEW            view_state                [A] leader -> all: new group view
    HEARTBEAT       vc                        [B] every server -> every server, carries delivered VC (= acks)
    MCAST           origin, vc, event         [C] causal multicast of one chat event
    NACK            origin, seqs              [C] "I am missing these sequence numbers of `origin`"

TCP between servers
    STATE_SNAPSHOT  log, vc, view_state       [A] leader -> new server: full chat log
    ELECTION        candidate                 [B] LCR: candidate uuid travelling round the ring
    ELECTED         leader                    [B] LCR: announcement of the winner

TCP client <-> server
    LOGIN           req_id, username, vc      client -> server
    REQUEST         req_id, op, args, vc      client -> server, op is an `Op`
    RESPONSE        req_id, ok, error, data, vc   server -> client
    EVENT           event, vc                 server -> client: a delivered chat event
    PING / PONG     (none)                    client liveness, every CLIENT_PING_INTERVAL
"""

from __future__ import annotations

import json
from enum import StrEnum

from .config import MAX_DATAGRAM


class ProtocolError(ValueError):
    """A message could not be parsed or is not part of the protocol."""


class DatagramTooLarge(ValueError):
    """An encoded datagram exceeds MAX_DATAGRAM bytes."""


class MsgType(StrEnum):
    # discovery (UDP broadcast)
    HELLO = "HELLO"
    DISCOVER = "DISCOVER"
    # server-to-server (UDP unicast)
    WELCOME = "WELCOME"
    DISCOVER_REPLY = "DISCOVER_REPLY"
    VIEW = "VIEW"
    HEARTBEAT = "HEARTBEAT"
    MCAST = "MCAST"
    NACK = "NACK"
    # server-to-server (TCP)
    STATE_SNAPSHOT = "STATE_SNAPSHOT"
    ELECTION = "ELECTION"
    ELECTED = "ELECTED"
    # client <-> server (TCP)
    LOGIN = "LOGIN"
    REQUEST = "REQUEST"
    RESPONSE = "RESPONSE"
    EVENT = "EVENT"
    PING = "PING"
    PONG = "PONG"


class Channel(StrEnum):
    BROADCAST = "udp-broadcast"
    UDP = "udp"
    TCP = "tcp"


# Which transport each message travels on. Used for documentation and sanity checks.
CHANNEL_OF: dict[MsgType, Channel] = {
    MsgType.HELLO: Channel.BROADCAST,
    MsgType.DISCOVER: Channel.BROADCAST,
    MsgType.WELCOME: Channel.UDP,
    MsgType.DISCOVER_REPLY: Channel.UDP,
    MsgType.VIEW: Channel.UDP,
    MsgType.HEARTBEAT: Channel.UDP,
    MsgType.MCAST: Channel.UDP,
    MsgType.NACK: Channel.UDP,
    MsgType.STATE_SNAPSHOT: Channel.TCP,
    MsgType.ELECTION: Channel.TCP,
    MsgType.ELECTED: Channel.TCP,
    MsgType.LOGIN: Channel.TCP,
    MsgType.REQUEST: Channel.TCP,
    MsgType.RESPONSE: Channel.TCP,
    MsgType.EVENT: Channel.TCP,
    MsgType.PING: Channel.TCP,
    MsgType.PONG: Channel.TCP,
}


class Op(StrEnum):
    """Operations a client can request (REQUEST.op)."""

    POST = "post"        # args: channel, text
    REPLY = "reply"      # args: target, text
    REACT = "react"      # args: target, emoji
    EDIT = "edit"        # args: target, text
    DELETE = "delete"    # args: target
    JOIN = "join"        # args: channel
    LEAVE = "leave"      # args: channel
    HISTORY = "history"  # args: channel        -> data: {"events": [...]}
    WHO = "who"          # args: channel        -> data: {"users": [...]}


def make(type_: MsgType, src: str, view: int | None = None, **fields) -> dict:
    """Build a message with the common envelope."""
    msg = {"type": str(type_), "src": src, "view": view}
    msg.update(fields)
    return msg


def encode(msg: dict) -> bytes:
    """Serialise a message to compact UTF-8 JSON."""
    return json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def encode_datagram(msg: dict) -> bytes:
    """Serialise a message for UDP and enforce the size limit."""
    data = encode(msg)
    if len(data) > MAX_DATAGRAM:
        raise DatagramTooLarge(
            f"{msg.get('type')} datagram is {len(data)} bytes (limit {MAX_DATAGRAM})"
        )
    return data


def decode(data: bytes) -> dict:
    """Parse and validate the envelope of a received message."""
    try:
        msg = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError(f"not valid JSON: {exc}") from exc
    if not isinstance(msg, dict):
        raise ProtocolError("message is not a JSON object")
    try:
        msg["type"] = MsgType(msg.get("type"))
    except ValueError as exc:
        raise ProtocolError(f"unknown message type {msg.get('type')!r}") from exc
    return msg
