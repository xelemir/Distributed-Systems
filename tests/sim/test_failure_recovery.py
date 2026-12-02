import pytest

from threadchat.common.config import HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, SERVER_PROBE_TIMEOUT
from threadchat.common.messages import MsgType
from threadchat.common.view import GroupView
from threadchat.server.failure_detector import FailureDetector
from threadchat.server.membership import Membership
from threadchat.sim.simulator import Simulator

HEARTBEAT_TIMEOUT = HEARTBEAT_INTERVAL * HEARTBEAT_MISSES
RECOVERY_TIME = HEARTBEAT_TIMEOUT + SERVER_PROBE_TIMEOUT + 2


def established_group(count=3):
    sim = Simulator(delay=0.01)
    envs = sorted((sim.add_node(f"S{i}") for i in range(count)), key=lambda env: env.self_addr)
    members = [Membership(env) for env in envs]
    for index, member in enumerate(members):
        member.start(bootstrap=index == 0)
        sim.run_for(1)
    view = GroupView(2 * count - 1, tuple(env.self_addr for env in envs), members[-1].me)
    assert all(member.view == view for member in members)
    return sim, members, view


def test_follower_crash_shrinks_the_view_without_an_election():
    sim, (a, b, c), view = established_group()
    elections = sim.deliveries(MsgType.ELECTION)
    sim.crash(b.env.name)
    sim.run_for(RECOVERY_TIME)

    assert a.view == c.view == view.without_member(b.me)
    assert c.view.leader == c.me
    assert sim.deliveries(MsgType.ELECTION) == elections


def test_leader_successor_waits_for_view_ack_then_lcr_elects_the_highest_survivor():
    sim, (a, b, c), view = established_group()
    elections = sim.deliveries(MsgType.ELECTION)
    # The old leader's successor cannot finish the repair while its VIEW is lost.
    sim.set_link(a.env.name, b.env.name, drop=1.0)
    sim.crash(c.env.name)
    sim.run_for(RECOVERY_TIME)

    repaired = view.without_member(c.me)
    assert a.view == repaired
    assert b.view == view
    assert sim.deliveries(MsgType.ELECTION) == elections

    sim.set_link(a.env.name, b.env.name, drop=0.0)
    sim.run_for(2)
    assert a.view == b.view == repaired.with_leader(b.me)
    assert sim.deliveries(MsgType.ELECTION)[len(elections)][2] == a.env.name

    joined = Membership(sim.add_node("joiner"))
    joined.start()
    sim.run_for(2)
    assert a.view == b.view == joined.view
    assert joined.view.contains(joined.me) and not joined.view.contains(c.me)
    assert sim.deliveries(MsgType.WELCOME)[-1][2] == b.env.name


def test_one_survivor_can_elect_itself_after_the_leader_crashes():
    sim, (a, b), view = established_group(count=2)
    sim.crash(b.env.name)
    sim.run_for(RECOVERY_TIME)

    assert a.view == view.without_member(b.me).with_leader(a.me)


@pytest.mark.parametrize("crash", ("joiner", "coordinator", "follower"))
def test_single_crash_while_waiting_for_the_join_ack(monkeypatch, crash):
    sim, (a, b, leader), view = established_group()
    joiner = Membership(sim.add_node("joiner"))
    failed = {"joiner": joiner, "coordinator": leader, "follower": b}[crash]
    send_udp = joiner.env.send_udp

    def lose_join_ack(dest, msg):
        if msg["type"] != MsgType.VIEW_ACK or msg["view"] != view.version + 1:
            send_udp(dest, msg)

    monkeypatch.setattr(joiner.env, "send_udp", lose_join_ack)
    prior_elections = sim.deliveries(MsgType.ELECTION)
    joiner.start()
    sim.run_for(0.5)
    assert all(member.view.version == view.version + 1 for member in (a, b, leader, joiner))
    assert sim.deliveries(MsgType.ELECTION) == prior_elections
    serving_before_ack = joiner.serves_clients

    sim.crash(failed.env.name)
    sim.run_for(2 * RECOVERY_TIME)

    survivors = [member for member in (a, b, leader, joiner) if member is not failed]
    assert all(member.view == a.view for member in survivors)
    assert {peer.uuid for peer in a.view.members} == {member.me for member in survivors}
    assert a.view.leader == max(member.me for member in survivors)
    assert a.view.version > view.version + 1
    assert not serving_before_ack
    assert all(member.serves_clients for member in survivors)


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="a crash during ELECTED can leave two different membership views")
def test_follower_crash_during_elected_announcement_repairs_the_join_view(monkeypatch):
    sim, (forwarder, failed, old_leader), view = established_group()
    joiner = Membership(sim.add_node("joiner"))
    assert joiner.me > old_leader.me  # the seeded joiner wins the new election
    send_tcp = forwarder.env.send_tcp

    def crash_before_elected_arrives(dest, msg, on_fail=None):
        if (msg["type"] == MsgType.ELECTED and msg["view"] == view.version + 1
                and dest == failed.env.self_addr and not failed.env.crashed):
            sim.crash(failed.env.name)
        send_tcp(dest, msg, on_fail)

    monkeypatch.setattr(forwarder.env, "send_tcp", crash_before_elected_arrives)
    joiner.start()
    sim.run_for(3 * RECOVERY_TIME)
    if not failed.env.crashed:
        pytest.fail("the crash must interrupt forwarding of ELECTED")

    survivors = (forwarder, old_leader, joiner)
    recovered = forwarder.view
    assert all(member.view == recovered for member in survivors)
    assert set(recovered.members) == {member.env.self_addr for member in survivors}
    assert recovered.leader == max(member.me for member in survivors)


@pytest.mark.parametrize("missing_view", ("successor", "other"))
def test_coordinator_crash_during_partial_join_view_delivery(monkeypatch, missing_view):
    sim, (successor, other, leader), view = established_group()
    joiner = Membership(sim.add_node("joiner"))
    send_udp = leader.env.send_udp
    lagging = successor if missing_view == "successor" else other

    def lose_one_member_view(dest, msg):
        if msg["type"] != MsgType.VIEW or dest != lagging.env.self_addr:
            send_udp(dest, msg)

    monkeypatch.setattr(leader.env, "send_udp", lose_one_member_view)
    joiner.start()
    sim.run_for(0.5)
    assert other.view == view
    if lagging is successor:
        assert successor.view == view and joiner.view.version == 0
    else:
        assert successor.view.version == view.version + 1
        assert joiner.view == successor.view

    sim.crash(leader.env.name)
    sim.run_for(2 * RECOVERY_TIME)

    assert successor.view == other.view == joiner.view
    assert not joiner.view.contains(leader.me)
    assert joiner.view.leader == max(successor.me, other.me, joiner.me)
    assert joiner.serves_clients


def test_tentative_join_survives_lost_welcomes_while_the_joiner_answers_probes(monkeypatch):
    sim, (a, b, leader), view = established_group()
    joiner = Membership(sim.add_node("joiner"))
    send_udp = leader.env.send_udp
    drop_welcome = True

    def delay_welcome(dest, msg):
        if not drop_welcome or msg["type"] != MsgType.WELCOME:
            send_udp(dest, msg)

    monkeypatch.setattr(leader.env, "send_udp", delay_welcome)
    joiner.start()
    sim.run_for(2 * RECOVERY_TIME)

    assert joiner.view.version == 0
    assert a.view == b.view == leader.view
    assert leader.view.version == view.version + 1 and leader.view.contains(joiner.me)
    assert any(src == joiner.env.name and dst == leader.env.name
               for _, _, src, dst, _ in sim.deliveries(MsgType.SERVER_ALIVE))

    drop_welcome = False
    sim.run_for(2)
    assert a.view == b.view == leader.view == joiner.view
    assert joiner.view.leader == max(a.me, b.me, leader.me, joiner.me)
    assert joiner.serves_clients


@pytest.mark.parametrize("index", (1, 2))
def test_lost_udp_heartbeats_leave_a_tcp_reachable_server_in_the_view(index):
    sim, members, view = established_group()
    peer = members[index]
    elections = sim.deliveries(MsgType.ELECTION)
    sim.set_link(peer.env.name, "*", drop=1.0)
    sim.run_for(2 * RECOVERY_TIME)

    assert all(member.view == view for member in members)
    assert any(src == peer.env.name for _, _, src, _, _ in sim.deliveries(MsgType.SERVER_ALIVE))
    assert sim.deliveries(MsgType.ELECTION) == elections


def test_probe_requires_an_application_reply_before_its_deadline():
    sim = Simulator(delay=0.01)
    a, silent = sim.add_node("A"), sim.add_node("silent")
    unreachable = []
    detector = FailureDetector(a, unreachable.append)
    detector.watch(GroupView(1, (a.self_addr, silent.self_addr)))
    detector.start()
    sim.run_for(HEARTBEAT_TIMEOUT + SERVER_PROBE_TIMEOUT - 0.1)

    assert sim.deliveries(MsgType.SERVER_PROBE)
    assert not unreachable  # A sent to an open endpoint and is still waiting for its reply.
    sim.run_for(0.2)
    assert unreachable == [silent.self_addr]
