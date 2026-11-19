import socket
import struct
import threading

import pytest

from threadchat.common.framing import recv_msg, send_msg
from threadchat.common.messages import MsgType, ProtocolError, encode, make


@pytest.fixture
def pair():
    a, b = socket.socketpair()
    yield a, b
    a.close()
    b.close()


def test_roundtrip_several_messages(pair):
    a, b = pair
    send_msg(a, make(MsgType.PING, "x"))
    send_msg(a, make(MsgType.REQUEST, "x", req_id="r1", op="post", args={"text": "héllo 👋"}))
    assert recv_msg(b)["type"] == MsgType.PING
    second = recv_msg(b)
    assert second["args"]["text"] == "héllo 👋"


def test_partial_reads(pair):
    a, b = pair
    data = encode(make(MsgType.PONG, "x"))
    frame = struct.pack("!I", len(data)) + data

    def trickle():
        for i in range(len(frame)):
            a.send(frame[i:i + 1])

    t = threading.Thread(target=trickle)
    t.start()
    assert recv_msg(b)["type"] == MsgType.PONG
    t.join()


def test_clean_eof_returns_none(pair):
    a, b = pair
    a.close()
    assert recv_msg(b) is None


def test_eof_inside_frame_raises(pair):
    a, b = pair
    a.sendall(struct.pack("!I", 100) + b'{"type"')
    a.close()
    with pytest.raises(ConnectionError):
        recv_msg(b)


def test_oversized_frame_rejected(pair):
    a, b = pair
    a.sendall(struct.pack("!I", 2**31))
    with pytest.raises(ProtocolError):
        recv_msg(b)
