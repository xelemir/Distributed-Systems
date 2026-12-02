import pytest

from threadchat.common.config import DISCOVERY_ATTEMPTS, DISCOVERY_INTERVAL, VIEW_RETRY_INTERVAL
from threadchat.common.messages import MsgType, make
from threadchat.common.view import GroupView
from threadchat.server.membership import Membership
from threadchat.sim.simulator import Simulator


def add(sim, name, *, bootstrap=False):
    membership = Membership(sim.add_node(name))
    membership.start(bootstrap)
    return membership


def assert_group(version, *members):
    nodes = tuple(member.env.self_addr for member in members)
    view = GroupView(version, nodes, max(node.uuid for node in nodes))
    assert all(member.view == view for member in members)
    return view


def test_bootstrap_and_two_joins_follow_the_elected_coordinator():
    sim = Simulator(delay=0.01)
    a = add(sim, "A", bootstrap=True)
    assert_group(1, a)

    b = add(sim, "B")
    sim.run_for(1)
    first_election = assert_group(3, a, b)
    assert first_election.leader == b.me  # seed 0 gives B a larger UUID than A

    c = add(sim, "C")
    sim.run_for(1)
    assert_group(5, a, b, c)
    assert [src for _, _, src, _, _ in sim.deliveries(MsgType.WELCOME)] == ["A", "B"]


@pytest.mark.parametrize("lost_type", (MsgType.WELCOME, MsgType.VIEW, MsgType.VIEW_ACK))
def test_join_retries_a_lost_packet_before_starting_lcr(monkeypatch, lost_type):
    sim = Simulator()
    a = add(sim, "A", bootstrap=True)
    b = add(sim, "B")
    sim.run_for(1)
    assert_group(3, a, b)
    c = Membership(sim.add_node("C"))
    dropped = []

    def lose_one(send_udp):
        def send(dest, msg):
            if msg["type"] == lost_type and not dropped:
                dropped.append(msg)
                return
            send_udp(dest, msg)
        return send

    for member in (a, b, c):
        monkeypatch.setattr(member.env, "send_udp", lose_one(member.env.send_udp))
    prior_elections = sim.deliveries(MsgType.ELECTION)
    c.start()

    sim.run_for(VIEW_RETRY_INTERVAL / 2)
    assert dropped
    assert sim.deliveries(MsgType.ELECTION) == prior_elections
    sim.run_for(2 * VIEW_RETRY_INTERVAL)
    assert_group(5, a, b, c)


def test_concurrent_joins_keep_retrying_while_an_update_is_pending():
    sim = Simulator(delay=0.01)
    a = add(sim, "A", bootstrap=True)
    sim.set_link("A", "B", drop=1.0)
    b, c = add(sim, "B"), add(sim, "C")
    sim.run_for((DISCOVERY_ATTEMPTS + 1) * DISCOVERY_INTERVAL)

    assert a.view == GroupView(2, (a.env.self_addr, b.env.self_addr))
    assert b.view.version == c.view.version == 0
    assert not sim.deliveries(MsgType.ELECTION)

    sim.set_link("A", "B", drop=0.0)
    sim.run_for(4 * VIEW_RETRY_INTERVAL)
    assert_group(5, a, b, c)


def test_silence_does_not_create_a_new_group():
    sim = Simulator()
    a, b = add(sim, "A"), add(sim, "B")
    sim.run_for((DISCOVERY_ATTEMPTS + 1) * DISCOVERY_INTERVAL)

    assert a.discovery.peers == (b.env.self_addr,)
    assert a.view.version == b.view.version == 0
    assert a.view.leader is b.view.leader is None
    assert not sim.deliveries(MsgType.WELCOME)


def test_follower_cannot_install_a_view_at_the_leader():
    sim = Simulator()
    a = add(sim, "A", bootstrap=True)
    b = add(sim, "B")
    sim.run_for(1)
    stable = assert_group(3, a, b)
    follower, leader = (a, b) if stable.leader == b.me else (b, a)
    outsider = sim.add_node("C")
    proposed = GroupView(stable.version + 1, (*stable.members, outsider.self_addr))
    follower.env.send_udp(leader.env.self_addr, make(MsgType.VIEW, follower.me, proposed.version,
                                                    view_state=proposed.to_dict()))
    sim.run_for(1)
    assert_group(3, a, b)
