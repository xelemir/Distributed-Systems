import pytest

from threadchat.common.chat import ChatEvent, ChatLog, Kind
from threadchat.common.config import NACK_BATCH
from threadchat.common.messages import MsgType
from threadchat.common.view import GroupView
from threadchat.server.failure_detector import FailureDetector
from threadchat.server.membership import Membership
from threadchat.server.replicator import CausalReplicator
from threadchat.sim.simulator import Simulator


class Replica:
    def __init__(self, sim, name, *, bootstrap=False):
        self.env = sim.add_node(name)
        self.membership = Membership(self.env, delivered_clock=lambda: self.replicator.vc,
                                     copied_clock=lambda: self.replicator.copied_vc,
                                     visible_clock=lambda: self.replicator.visible_vc,
                                     on_view_change=lambda view: self.replicator.view_changed(view),
                                     export_snapshot=lambda: self.replicator.export_snapshot(),
                                     install_snapshot=lambda vc, records: self.replicator.install_snapshot(vc, records))
        self.replicator = CausalReplicator(self.env, lambda: self.membership.view)
        self.delivered = []
        self.replicator.on_deliver(lambda event: self.delivered.append(event.id))
        self.visible = []
        self.replicator.on_visible(lambda event: self.visible.append(event.id))
        self.replicator.on_visible(lambda event: self.membership.check_join_ready())
        self.membership.start(bootstrap)

    def send(self, id_, *, target=None, text="message"):
        kind = Kind.REPLY if target else Kind.POST
        self.replicator.submit(ChatEvent(id_, kind, self.env.name, self.env.self_addr.uuid,
                                         self.env.now(), channel="general", target=target, text=text))


def cluster(*names):
    sim = Simulator(delay=0.01)
    replicas = []
    for index, name in enumerate(names):
        replicas.append(Replica(sim, name, bootstrap=index == 0))
        sim.run_for(1)
    assert all(len(r.membership.view) == len(names) for r in replicas)
    return sim, replicas


def test_reply_from_another_origin_waits_for_the_parent():
    sim, (a, b, c) = cluster("A", "B", "C")
    sim.set_link("A", "C", delay=0.6)
    a.send("question")
    sim.run_for(0.05)
    assert b.delivered == ["question"]
    assert not c.delivered

    b.send("answer", target="question")
    sim.run_for(0.015)
    assert c.replicator.pending_count == 1 and not c.delivered

    sim.run_for(1)
    assert a.delivered == b.delivered == c.delivered == ["question", "answer"]
    assert c.replicator.pending_count == 0


def test_five_replicas_deliver_a_cross_server_reply_under_udp_loss():
    sim = Simulator(seed=0, delay=(0.005, 0.06), drop=0.25)
    replicas = []
    for index in range(5):
        replicas.append(Replica(sim, f"S{index + 1}", bootstrap=index == 0))
        sim.run_for(17)
    view = replicas[0].membership.view
    assert len(view) == 5
    assert all(replica.membership.view == view and replica.membership.serves_clients for replica in replicas)

    first, second, *_, last = replicas
    # Guarantee that one chat datagram is lost in addition to the seeded background loss.
    sim.set_link(first.env.name, last.env.name, drop=1.0)
    first.send("question")
    sim.set_link(first.env.name, last.env.name, drop=0.25)
    sim.run_for(9)
    assert second.visible == ["question"]
    second.send("answer", target="question")
    sim.run_for(18)

    assert any(action == "drop" and kind == MsgType.MCAST and src == first.env.name and dst == last.env.name
               for _, action, src, dst, kind in sim.trace)
    assert all(replica.visible == ["question", "answer"] for replica in replicas)


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="concurrent edits are applied in each replica's local delivery order")
def test_concurrent_edits_to_the_same_post_converge():
    sim, replicas = cluster("A", "B", "C")
    logs = [ChatLog() for _ in replicas]
    for replica, log in zip(replicas, logs):
        replica.replicator.on_visible(log.apply)

    first, second, _ = replicas
    first.send("post", text="original")
    sim.run_for(5)
    assert all(log.messages["post"].text == "original" for log in logs)

    # One username can have concurrent sessions on different servers.
    for replica, name, log in zip((first, second), ("edit-a", "edit-b"), logs):
        edit = ChatEvent(name, Kind.EDIT, first.env.name, replica.env.self_addr.uuid, sim.time,
                         channel="general", target="post", text=name)
        assert log.check(edit) is None
        replica.replicator.submit(edit)
    sim.run_for(5)

    if not all({event.id for event in log.events} == {"post", "edit-a", "edit-b"} for log in logs):
        pytest.fail("both edits must be applied on every replica before comparing text")
    texts = {log.messages["post"].text for log in logs}
    assert texts in ({"edit-a"}, {"edit-b"})


def test_missing_same_origin_sequence_is_recovered_before_a_later_event():
    sim, (a, b) = cluster("A", "B")
    sim.set_link("A", "B", drop=1.0)
    a.send("first")
    sim.set_link("A", "B", drop=0.0)
    a.send("second")
    sim.run_for(0.015)
    assert not b.delivered and b.replicator.pending_count == 1

    sim.run_for(1)
    assert b.delivered == ["first", "second"]
    assert sim.deliveries(MsgType.NACK)


def test_heartbeat_recovers_a_lost_tail_even_after_the_first_nack_is_lost():
    sim, (a, b, c) = cluster("A", "B", "C")
    sim.set_link("A", "B", drop=1.0)
    a.send("tail")
    sim.set_link("A", "B", drop=0.0)
    sim.set_link("B", "*", drop=1.0)
    sim.run_for(1.25)
    assert c.delivered == ["tail"] and not b.delivered
    assert any(kind == MsgType.NACK and action == "drop" and src == "B"
               for _, action, src, _, kind in sim.trace)

    sim.set_link("B", "*", drop=0.0)
    sim.run_for(3)
    assert a.delivered == b.delivered == c.delivered == ["tail"]


def test_surviving_replica_retransmits_after_the_original_sender_leaves(monkeypatch):
    sim, (a, b, c) = cluster("A", "B", "C")
    sim.set_link("A", "C", drop=1.0)
    a.send("from-a")
    sim.run_for(0.02)
    assert b.delivered == ["from-a"] and not c.delivered
    origin = a.env.self_addr.uuid
    send_udp = c.env.send_udp

    def wait_for_repaired_view(dest, msg):
        if msg["type"] != MsgType.NACK or not c.membership.view.contains(origin):
            send_udp(dest, msg)

    monkeypatch.setattr(c.env, "send_udp", wait_for_repaired_view)
    sim.crash("A")
    sim.run_for(12)

    assert not c.membership.view.contains(origin)
    assert c.delivered == ["from-a"] and c.replicator.vc[origin] == 1
    assert any(src == "B" and dst == "C" for _, _, src, dst, _ in sim.deliveries(MsgType.MCAST))


def test_new_member_receives_old_events_in_multiple_snapshot_frames(monkeypatch):
    from threadchat.server import state_transfer

    monkeypatch.setattr(state_transfer, "SNAPSHOT_CHUNK_BYTES", 256)
    sim, (a, b) = cluster("A", "B")
    posts = [f"post{i}" for i in range(NACK_BATCH + 5)]
    for post in posts:
        a.send(post)
    sim.run_for(3)
    assert a.visible == b.visible == posts

    c = Replica(sim, "C")
    sim.run_for(5)
    assert a.delivered == b.delivered == c.delivered == posts
    assert c.replicator.pending_count == 0
    assert len(sim.deliveries(MsgType.STATE_SNAPSHOT)) > 4


def test_large_json_envelope_uses_tcp_without_losing_the_event():
    sim, (a, b) = cluster("A", "B")
    a.send("long", text='"' * 600)
    sim.run_for(1)

    assert b.delivered == ["long"]
    assert [action for _, action, _, _, _ in sim.deliveries(MsgType.MCAST)] == ["send-tcp"]


def test_large_ack_clock_keeps_the_udp_heartbeat_and_sends_acks_over_tcp():
    sim = Simulator(delay=0.01)
    a, b = sim.add_node("A"), sim.add_node("B")
    clock = {f"{index:032x}": 1 for index in range(50)}
    detector = FailureDetector(a, lambda peer: None, lambda: clock)
    detector.watch(GroupView(1, (a.self_addr, b.self_addr)))
    received = {}
    b.on(MsgType.HEARTBEAT, lambda msg, origin: received.update({origin.kind: msg.get("vc")}))
    detector.start()
    sim.run_for(0.05)

    assert received == {"tcp": clock, "udp": None}


def test_visible_clock_excludes_locally_delivered_events_with_no_second_copy(monkeypatch):
    sim, (a, b, c) = cluster("A", "B", "C")
    send_udp = a.env.send_udp
    block_event = True

    def drop_unconfirmed(dest, msg):
        if not block_event or msg["type"] != MsgType.MCAST or msg["event"]["id"] != "unconfirmed":
            send_udp(dest, msg)

    monkeypatch.setattr(a.env, "send_udp", drop_unconfirmed)
    a.send("unconfirmed")
    b.send("independent")
    sim.run_for(3)

    assert a.delivered == ["unconfirmed", "independent"]
    assert a.visible == ["independent"]
    assert a.replicator.visible_vc.get(a.env.self_addr.uuid, 0) == 0

    block_event = False
    sim.run_for(4)
    assert set(a.visible) == set(b.visible) == set(c.visible) == {"unconfirmed", "independent"}


def test_a_replicated_server_waits_for_a_second_copy_even_after_the_view_shrinks():
    sim, (a, b) = cluster("A", "B")
    sim.set_link("A", "B", drop=1.0)
    a.send("waiting")
    sim.crash("B")
    sim.run_for(10)

    assert len(a.membership.view) == 1
    assert a.delivered == ["waiting"] and not a.visible

    replacement = Replica(sim, "C")
    sim.run_for(8)
    assert a.visible == replacement.visible == ["waiting"]


def test_joiner_catches_up_to_a_fixed_target_before_the_election(monkeypatch):
    sim, (a, b) = cluster("A", "B")
    a.send("question")
    sim.run_for(3)
    leader = a if a.membership.view.leader == a.env.self_addr.uuid else b
    stable_view = leader.membership.view
    send_tcp = leader.env.send_tcp
    withheld = []

    def delay_snapshot_end(dest, msg, on_fail=None):
        if msg["type"] == MsgType.STATE_SNAPSHOT and "vc" in msg:
            withheld.append((dest, msg))
        else:
            send_tcp(dest, msg, on_fail)

    monkeypatch.setattr(leader.env, "send_tcp", delay_snapshot_end)
    c = Replica(sim, "C")
    sim.run_for(0.1)
    assert withheld and not c.delivered and not c.membership.serves_clients
    assert a.membership.view == b.membership.view == stable_view

    b.send("answer", target="question")
    sim.run_for(3)
    assert leader.visible == ["question", "answer"]
    assert not c.delivered
    block_answer = True

    def delay_answer(send_udp):
        def send(dest, msg):
            if (block_answer and dest == c.env.self_addr and msg["type"] == MsgType.MCAST
                    and msg["event"]["id"] == "answer"):
                return
            send_udp(dest, msg)
        return send

    for replica in (a, b):
        monkeypatch.setattr(replica.env, "send_udp", delay_answer(replica.env.send_udp))
    elections = sim.deliveries(MsgType.ELECTION)
    send_tcp(*withheld[0])
    sim.run_for(0.5)
    assert c.visible == ["question"]
    assert c.membership.view.version == stable_view.version + 1
    assert not c.membership.serves_clients
    assert sim.deliveries(MsgType.ELECTION) == elections

    block_answer = False
    sim.run_for(4)
    assert c.membership.serves_clients and a.membership.view == b.membership.view == c.membership.view
    assert c.visible == ["question", "answer"]
    assert any(src == "C" for _, _, src, _, _ in sim.deliveries(MsgType.NACK))


def test_snapshot_retry_recovers_a_lost_tcp_part_without_admitting_early(monkeypatch):
    sim, (a, b) = cluster("A", "B")
    a.send("retained")
    sim.run_for(3)
    leader = a if a.membership.view.leader == a.env.self_addr.uuid else b
    stable_view = leader.membership.view
    send_tcp = leader.env.send_tcp
    dropped = []

    def drop_first_data_frame(dest, msg, on_fail=None):
        if msg["type"] == MsgType.STATE_SNAPSHOT and "records" in msg and not dropped:
            dropped.append(msg)
            return
        send_tcp(dest, msg, on_fail)

    monkeypatch.setattr(leader.env, "send_tcp", drop_first_data_frame)
    c = Replica(sim, "C")
    sim.run_for(1)
    assert dropped and not c.delivered and c.membership.view.version == 0
    assert a.membership.view == b.membership.view == stable_view

    sim.run_for(4)
    assert c.visible == ["retained"]
    assert c.membership.serves_clients and a.membership.view == b.membership.view == c.membership.view


def test_join_retries_after_the_coordinator_crashes_before_sending_the_target(monkeypatch):
    sim, replicas = cluster("A", "B", "C")
    leader = next(replica for replica in replicas if replica.membership.view.leader == replica.env.self_addr.uuid)
    first, second = [replica for replica in replicas if replica is not leader]
    first.send("question")
    sim.run_for(3)
    send_tcp = leader.env.send_tcp
    withheld_end = []

    def hold_snapshot_end_and_target(dest, msg, on_fail=None):
        if msg["type"] == MsgType.STATE_SNAPSHOT and "vc" in msg:
            withheld_end.append((dest, msg))
        elif msg["type"] != MsgType.STATE_TARGET:
            send_tcp(dest, msg, on_fail)

    monkeypatch.setattr(leader.env, "send_tcp", hold_snapshot_end_and_target)
    joiner = Replica(sim, "D")
    sim.run_for(0.1)
    assert withheld_end
    second.send("answer", target="question")
    sim.run_for(3)
    assert all(replica.visible == ["question", "answer"] for replica in replicas)

    send_tcp(*withheld_end[0])
    sim.run_for(0.5)
    assert joiner.membership.view == leader.membership.view
    assert joiner.visible == ["question"]
    assert not joiner.membership.serves_clients

    sim.crash(leader.env.name)
    sim.run_for(18)

    assert joiner.membership.serves_clients
    assert first.membership.view == second.membership.view == joiner.membership.view
    assert not joiner.membership.view.contains(leader.env.self_addr.uuid)
    assert all(replica.visible == ["question", "answer"] for replica in (first, second, joiner))


def test_bad_snapshot_is_atomic_and_installing_it_twice_is_idempotent():
    sim, (a, b) = cluster("A", "B")
    a.send("question")
    sim.run_for(3)
    b.send("answer", target="question")
    sim.run_for(3)
    vc, records = a.replicator.export_snapshot()

    env = sim.add_node("C")
    c = CausalReplicator(env, lambda: GroupView.initial(env.self_addr))
    delivered = []
    c.on_visible(lambda event: delivered.append(event.id))
    assert not c.install_snapshot(vc, records[:-1])
    assert not c.install_snapshot(vc, list(reversed(records)))
    assert not delivered and not c.visible_vc

    assert c.install_snapshot(vc, records)
    assert c.install_snapshot(vc, records)
    assert delivered == ["question", "answer"] and c.visible_vc == vc
