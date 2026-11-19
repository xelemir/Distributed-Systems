import pytest

from threadchat.common.faults import FaultInjector, parse_delay
from threadchat.common.ids import NodeAddr, new_id
from threadchat.common.messages import (
    CHANNEL_OF, DatagramTooLarge, MsgType, ProtocolError, decode, encode, encode_datagram, make,
)
from threadchat.common.netinfo import parse_linux_ip_addr, parse_macos_ifconfig
from threadchat.common.vclock import leq, merge
from threadchat.common.view import GroupView


def addr(uuid: str, name: str = "S") -> NodeAddr:
    return NodeAddr(uuid, name, "10.0.0.1", 6000, 7000)


def test_every_message_type_has_a_channel():
    assert set(CHANNEL_OF) == set(MsgType)


def test_encode_decode_roundtrip():
    msg = make(MsgType.HEARTBEAT, "abc", view=3, vc={"abc": 4})
    back = decode(encode(msg))
    assert back == msg and back["type"] is MsgType.HEARTBEAT


def test_unknown_type_and_garbage_rejected():
    with pytest.raises(ProtocolError):
        decode(b'{"type":"NOPE"}')
    with pytest.raises(ProtocolError):
        decode(b"not json")
    with pytest.raises(ProtocolError):
        decode(b"[1,2]")


def test_oversized_datagram_rejected():
    with pytest.raises(DatagramTooLarge):
        encode_datagram(make(MsgType.MCAST, "x", event={"text": "a" * 1300}))
    encode_datagram(make(MsgType.MCAST, "x", event={"text": "a" * 500}))


def test_node_addr_identity_is_uuid():
    a = NodeAddr("aa", "S1", "1.2.3.4", 1, 2)
    same = NodeAddr("aa", "renamed", "5.6.7.8", 3, 4)
    assert a == same and hash(a) == hash(same)
    assert NodeAddr.from_dict(a.to_dict()) == a
    assert sorted([addr("cc"), addr("aa"), addr("bb")])[0].uuid == "aa"
    assert len(new_id()) == 32


def test_view_ring_order_and_successor():
    view = GroupView(1, (addr("cc"), addr("aa"), addr("bb")), leader="cc")
    assert [m.uuid for m in view.members] == ["aa", "bb", "cc"]
    assert view.successor("aa").uuid == "bb"
    assert view.successor("cc").uuid == "aa"           # wraps around
    assert view.successor("aa", skip={"bb"}).uuid == "cc"  # skip a failed successor
    assert GroupView.initial(addr("aa")).successor("aa") is None


def test_view_changes_bump_version():
    view = GroupView.initial(addr("aa"))
    v1 = view.with_member(addr("bb"))
    v2 = v1.with_leader("bb")
    v3 = v2.without_member("bb")
    assert [v.version for v in (view, v1, v2, v3)] == [0, 1, 2, 3]
    assert v3.leader is None and not v3.contains("bb")
    assert GroupView.from_dict(v2.to_dict()) == v2


def test_vector_clock_helpers():
    assert merge({"a": 1, "b": 5}, {"a": 3}) == {"a": 3, "b": 5}
    assert leq({"a": 1}, {"a": 1, "b": 2})
    assert not leq({"a": 2}, {"a": 1})
    assert leq({}, {})


def test_fault_injector():
    f = FaultInjector(drop=1.0, seed=1)
    assert f.decide("S2") is None
    f.set_drop(0.0)
    f.set_delay("S2", 0.5)
    assert f.decide("S2", "uuid") == 0.5
    assert f.decide("S3", "uuid") == 0.0
    assert parse_delay("S2:2000") == ("S2", 2.0)
    with pytest.raises(ValueError):
        parse_delay("S2")


LINUX = """\
1: lo    inet 127.0.0.1/8 scope host lo\\       valid_lft forever preferred_lft forever
3: wlp2s0    inet 172.20.10.4/28 brd 172.20.10.15 scope global dynamic noprefixroute wlp2s0\\
4: docker0    inet 172.17.0.1/16 scope global docker0\\
"""

MACOS = """\
lo0: flags=8049<UP,LOOPBACK,RUNNING,MULTICAST> mtu 16384
\tinet 127.0.0.1 netmask 0xff000000
en0: flags=8863<UP,BROADCAST,SMART,RUNNING,SIMPLEX,MULTICAST> mtu 1500
\tinet 172.20.10.3 netmask 0xfffffff0 broadcast 172.20.10.15
"""


def test_broadcast_address_parsing():
    assert parse_linux_ip_addr(LINUX, "172.20.10.4") == "172.20.10.15"
    assert parse_linux_ip_addr(LINUX, "172.17.0.1") == "172.17.255.255"  # no brd: computed
    assert parse_linux_ip_addr(LINUX, "10.9.9.9") is None
    assert parse_macos_ifconfig(MACOS, "172.20.10.3") == "172.20.10.15"
    assert parse_macos_ifconfig(MACOS, "127.0.0.1") == "127.255.255.255"
