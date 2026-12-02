"""End-to-end slice: a real server on loopback with two real client sessions."""

import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from threadchat.client import __main__ as client_main
from threadchat.client import discovery as client_discovery
from threadchat.client import session as client_session
from threadchat.client.session import ClientSession, RequestFailed
from threadchat.common import framing
from threadchat.common.chat import Kind
from threadchat.common.config import HEARTBEAT_INTERVAL, HEARTBEAT_MISSES, SERVER_PROBE_TIMEOUT
from threadchat.common.env import RealEnv
from threadchat.common.messages import MsgType, Op, encode, make
from threadchat.common.vclock import leq
from threadchat.common.view import GroupView
from threadchat.server import failure_detector
from threadchat.server.membership import Membership
from threadchat.server.node import ServerNode


def wait_for(condition, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.02)
    return False


@pytest.fixture
def server():
    node = ServerNode("S1", ip="127.0.0.1", enable_discovery=False)
    node.start_in_background()
    yield node
    node.stop()


def client(server, name):
    events = []
    session = ClientSession(name)
    session.set_callbacks(events.append, lambda text: None)
    session.connect(("127.0.0.1", server.me.tcp_port))
    session.request(Op.JOIN, channel="general")
    return session, events


def test_post_reply_react_and_presence(server):
    alice, alice_events = client(server, "alice")
    bob, bob_events = client(server, "bob")

    question = alice.request(Op.POST, channel="general", text="Is the demo on Friday?")["id"]
    assert wait_for(lambda: question in bob.chatlog)

    answer = bob.request(Op.REPLY, target=question, text="Yes, 10:00")["id"]
    bob.request(Op.REACT, target=question, emoji="👍")
    assert wait_for(lambda: answer in alice.chatlog and alice.chatlog.messages[question].reactions)

    with alice.lock:
        thread = [(m.author, m.depth) for m in alice.chatlog.thread("general")]
    assert thread == [("alice", 0), ("bob", 1)]
    assert alice.request(Op.WHO, channel="general")["users"] == ["alice", "bob"]
    assert [e.kind for e in bob_events if e.author == "alice"][-1] == Kind.POST

    # only the author may edit
    with pytest.raises(RequestFailed):
        bob.request(Op.EDIT, target=question, text="hijacked")
    alice.request(Op.EDIT, target=question, text="Is the demo on Friday 6.2.?")
    assert wait_for(lambda: bob.chatlog.messages[question].edited)

    # a client that disconnects goes offline for the others
    bob.close()
    assert wait_for(lambda: "bob" not in alice.chatlog.who())
    alice.close()


def test_history_for_late_joiner_and_resent_request_is_deduplicated(server):
    alice, _ = client(server, "alice")
    first = alice.request(Op.POST, channel="general", text="first")["id"]

    # A request resent after a failover has the same req_id; it must not create a second message.
    assert first not in alice.pending  # answered requests are no longer pending
    resend = make(MsgType.REQUEST, "alice", req_id=first, op="post",
                  args={"channel": "general", "text": "first"}, vc=alice.vc())
    assert alice._call(resend).get("duplicate") is True

    carol, _ = client(server, "carol")
    with carol.lock:
        assert [m.text for m in carol.chatlog.thread("general")] == ["first"]
    assert len(server.chatlog.thread("general")) == 1
    alice.close()
    carol.close()


@pytest.mark.parametrize("operation", ("login", "history"))
@pytest.mark.xfail(strict=True, raises=ConnectionError,
                   reason="client history is sent in one TCP frame and an oversized response closes the connection")
def test_client_receives_history_larger_than_one_frame(server, monkeypatch, operation):
    # Use a smaller transport limit to exercise oversized responses with a short chat.
    monkeypatch.setattr(framing, "MAX_FRAME", 4096)
    alice = ClientSession("alice")
    bob = ClientSession("bob")
    try:
        alice.connect(server.me.tcp_addr)
        alice.request(Op.JOIN, channel="general")
        posts = [alice.request(Op.POST, channel="general", text=f"{index}: " + "x" * 500)["id"]
                 for index in range(8)]
        with alice.lock:
            assert sum(len(encode(event.to_dict())) for event in alice.chatlog.events
                       if event.kind == Kind.POST) > framing.MAX_FRAME

        if operation == "login":
            data = bob.connect(server.me.tcp_addr)
        else:
            data = alice.request(Op.HISTORY, channel="general")

        assert [event["id"] for event in data["events"] if event["kind"] == Kind.POST] == posts
    finally:
        alice.close()
        bob.close()


def test_login_rules(server):
    alice, _ = client(server, "alice")
    with pytest.raises(RequestFailed):
        ClientSession("alice").connect(("127.0.0.1", server.me.tcp_port))
    with pytest.raises(RequestFailed):
        ClientSession("two words").connect(("127.0.0.1", server.me.tcp_port))
    alice.close()


def test_lcr_updates_the_server_view_over_real_tcp():
    nodes = [ServerNode(name, ip="127.0.0.1", enable_discovery=False) for name in ("A", "B", "C")]
    view = GroupView(1, tuple(node.me for node in nodes))
    try:
        for node in nodes:
            node.start_in_background()
            node.env.post(node.install_view, view)
        assert wait_for(lambda: all(node.view == view for node in nodes))

        initiator = min(nodes, key=lambda node: node.me)
        initiator.env.post(initiator.election.start)
        expected = view.with_leader(max(node.me.uuid for node in nodes))
        assert wait_for(lambda: all(node.view == expected for node in nodes))
    finally:
        for node in nodes:
            node.stop()


def test_clients_on_different_servers_share_a_causal_thread():
    nodes = [ServerNode(name, ip="127.0.0.1", enable_discovery=False) for name in ("A", "B", "C")]
    view = GroupView(1, tuple(node.me for node in nodes), nodes[0].me.uuid)
    sessions = []
    try:
        for node in nodes:
            node.start_in_background()
            node.env.post(node.install_view, view)
        assert wait_for(lambda: all(node.view == view for node in nodes))

        for node, name in zip(nodes, ("alice", "bob", "carol")):
            session, _ = client(node, name)
            sessions.append(session)
        alice, bob, carol = sessions
        question = alice.request(Op.POST, channel="general", text="Question?")["id"]
        assert wait_for(lambda: question in bob.chatlog)
        answer = bob.request(Op.REPLY, target=question, text="Answer!")["id"]
        assert wait_for(lambda: all(answer in session.chatlog for session in sessions))

        events = carol.request(Op.HISTORY, channel="general")["events"]
        assert [e["id"] for e in events if e["kind"] in (Kind.POST, Kind.REPLY)] == [question, answer]
    finally:
        for session in sessions:
            session.close()
        for node in nodes:
            node.stop()


def test_client_without_connect_retries_discovery_then_logs_in_to_the_assignment(monkeypatch, capsys):
    a = ServerNode("A", ip="127.0.0.1", bcast="127.0.0.1", discovery_port=0, bootstrap=True)
    b = ServerNode("B", ip="127.0.0.1", bcast="127.0.0.1", discovery_port=0)
    b.env.bcast_addr = ("127.0.0.1", a.env.discovery.port)
    try:
        a.start_in_background()
        assert wait_for(lambda: a.view.leader == a.me.uuid)
        b.start_in_background()
        assigned, leader = sorted((a, b), key=lambda node: node.me)
        view = GroupView(3, (a.me, b.me), leader.me.uuid)
        assert wait_for(lambda: a.view == b.view == view)

        send_udp = leader.env.send_udp
        lookups = []

        def lose_first_assignment(dest, msg):
            if msg["type"] == MsgType.DISCOVER_REPLY:
                lookups.append(msg["req_id"])
                if len(lookups) == 1:
                    send_udp(dest, {**msg, "req_id": "unrelated", "assigned": leader.me.to_dict()})
                    return
            send_udp(dest, msg)

        def discover(bcast):
            reply = client_discovery.discover(bcast, port=leader.env.discovery.port)
            assert reply.assigned == assigned.me
            assert reply.backups == (leader.me,)
            return reply

        def check_connected(cli):
            try:
                assert cli.session.server["uuid"] == assigned.me.uuid
                cli.session.request(Op.JOIN, channel="general")
                assert cli.session.request(Op.WHO, channel="general")["users"] == ["alice"]
            finally:
                cli.session.close()

        monkeypatch.setattr(leader.env, "send_udp", lose_first_assignment)
        monkeypatch.setattr(client_discovery, "new_id", lambda: "0" * 32)
        monkeypatch.setattr(client_main, "discover", discover)
        monkeypatch.setattr(client_main, "setup_logging", lambda level: None)
        monkeypatch.setattr(client_main.ChatCLI, "run", check_connected)
        monkeypatch.setattr(sys, "argv", ["threadchat.client", "--username", "alice", "--bcast", "127.0.0.1"])
        client_main.main()

        assert lookups == ["0" * 32] * 2
        assert f"connected to {assigned.me.name} as alice" in capsys.readouterr().out
    finally:
        a.stop()
        b.stop()


def test_join_and_leader_recovery_use_real_udp_and_tcp_sockets():
    envs = [RealEnv(name, ip="127.0.0.1", discovery_port=0) for name in ("A", "B", "C")]
    members = [Membership(env) for env in envs]
    live_envs = envs.copy()

    def start(index, coordinator):
        # Use an isolated local discovery socket so the test needs no LAN broadcast.
        envs[index].bcast_addr = ("127.0.0.1", envs[coordinator].discovery.port)
        envs[index].post(members[index].start, index == 0)

    try:
        for env in envs:
            env.start()
            env.start_loop_thread()
        start(0, 0)
        assert wait_for(lambda: members[0].view.leader == members[0].me)

        start(1, 0)
        first = GroupView(3, tuple(env.self_addr for env in envs[:2]), max(m.me for m in members[:2]))
        assert wait_for(lambda: all(m.view == first for m in members[:2]))

        coordinator = 0 if first.leader == members[0].me else 1
        start(2, coordinator)
        final = GroupView(5, tuple(env.self_addr for env in envs), max(m.me for m in members))
        assert wait_for(lambda: all(m.view == final for m in members))

        leader = next(member for member in members if member.me == final.leader)
        live_envs.remove(leader.env)
        leader.env.stop()
        survivors = [member for member in members if member is not leader]
        recovered = final.without_member(leader.me).with_leader(max(m.me for m in survivors))
        timeout = HEARTBEAT_INTERVAL * HEARTBEAT_MISSES + SERVER_PROBE_TIMEOUT + 3
        assert wait_for(lambda: all(m.view == recovered for m in survivors), timeout=timeout)
    finally:
        for env in live_envs:
            env.stop()


def test_new_server_streams_history_before_accepting_clients(monkeypatch):
    a = ServerNode("A", ip="127.0.0.1", bcast="127.0.0.1", discovery_port=0, bootstrap=True)
    b = ServerNode("B", ip="127.0.0.1", bcast="127.0.0.1", discovery_port=0)
    b.env.bcast_addr = ("127.0.0.1", a.env.discovery.port)
    alice, bob = ClientSession("alice"), ClientSession("bob")
    try:
        a.start_in_background()
        assert wait_for(lambda: a.view.leader == a.me.uuid)
        alice.connect(a.me.tcp_addr)
        alice.request(Op.JOIN, channel="general")
        question = alice.request(Op.POST, channel="general", text="before the join")["id"]

        send_tcp = a.env.send_tcp
        withheld = []

        def delay_snapshot_end(dest, msg, on_fail=None):
            if msg["type"] == MsgType.STATE_SNAPSHOT and "vc" in msg:
                withheld.append((dest, msg))
            else:
                send_tcp(dest, msg, on_fail)

        monkeypatch.setattr(a.env, "send_tcp", delay_snapshot_end)
        b.start_in_background()
        assert wait_for(lambda: bool(withheld))
        assert not len(b.chatlog) and len(a.view) == 1
        with pytest.raises(RequestFailed, match="synchronizing"):
            bob.connect(b.me.tcp_addr)

        answer = alice.request(Op.REPLY, target=question, text="during the transfer")["id"]
        a.env.post(send_tcp, *withheld[0])

        assert wait_for(lambda: a.view == b.view and len(b.view) == 2 and b.view.leader is not None, timeout=6)
        data = bob.connect(b.me.tcp_addr)
        assert [e["id"] for e in data["events"] if e["kind"] in (Kind.POST, Kind.REPLY)] == [question, answer]
        assert bob.request(Op.WHO, channel="general")["users"] == ["alice"]
    finally:
        alice.close()
        bob.close()
        a.stop()
        b.stop()


@pytest.fixture
def failover_pair():
    a, b = [ServerNode(name, ip="127.0.0.1", bcast="127.0.0.1", discovery_port=0) for name in ("A", "B")]
    view = GroupView(1, (a.me, b.me), a.me.uuid)
    try:
        for node in (a, b):
            node.start_in_background()
            node.env.post(node.install_view, view)
        assert wait_for(lambda: a.view == b.view == view)
        yield a, b
    finally:
        a.stop()
        b.stop()


def test_failover_replays_a_write_with_the_same_id_after_the_old_server_crashes(failover_pair, monkeypatch):
    a, b = failover_pair
    statuses = []
    alice = ClientSession("alice", on_status=statuses.append)
    try:
        alice.connect(a.me.tcp_addr, backups=(b.me.tcp_addr,))
        alice.request(Op.JOIN, channel="general")
        lost = []
        reply = a.clients._reply

        def drop_write_reply(conn, req_id, *, error=None, data=None):
            if data and "id" in data:
                lost.append(req_id)
                return
            reply(conn, req_id, error=error, data=data)

        monkeypatch.setattr(a.clients, "_reply", drop_write_reply)
        with ThreadPoolExecutor(max_workers=1) as executor:
            posting = executor.submit(alice.request, Op.POST, channel="general", text="survives")
            assert wait_for(lambda: bool(lost) and lost[0] in b.chatlog)
            assert not posting.done()
            a.stop()
            assert posting.result(timeout=4) == {"id": lost[0], "duplicate": True}

        assert wait_for(lambda: "reconnected to B" in statuses)
        assert alice.server["uuid"] == b.me.uuid
        assert lost[0] not in alice.pending
        assert [event.id for event in b.chatlog.events if event.kind == Kind.POST] == lost
        assert lost[0] in {e["id"] for e in alice.request(Op.HISTORY, channel="general")["events"]}
    finally:
        alice.close()


def test_client_presence_and_rediscovery_after_a_leader_crash(failover_pair, monkeypatch):
    a, b = failover_pair
    monkeypatch.setattr(failure_detector, "HEARTBEAT_INTERVAL", 0.1)
    statuses = []
    rediscover = Event()

    def discover():
        if not rediscover.wait(10):
            raise TimeoutError("test did not release rediscovery")
        return client_discovery.discover("127.0.0.1", port=b.env.discovery.port)

    alice = ClientSession("alice", on_status=statuses.append, discover=discover)
    bob = ClientSession("bob")
    try:
        alice.connect(a.me.tcp_addr)
        alice.request(Op.JOIN, channel="general")
        bob.connect(b.me.tcp_addr)
        bob.request(Op.JOIN, channel="general")
        assert wait_for(lambda: bob.request(Op.WHO, channel="general")["users"] == ["alice", "bob"])
        observed = alice.vc()
        assert wait_for(lambda: leq(observed, b.replicator.vc))
        a.stop()

        assert wait_for(lambda: b.view.leader == b.me.uuid, timeout=7)
        assert not b.view.contains(a.me.uuid)
        assert bob.request(Op.WHO, channel="general")["users"] == ["bob"]

        rediscover.set()
        assert wait_for(lambda: "reconnected to B" in statuses)
        assert leq(observed, alice.vc())
        assert bob.request(Op.WHO, channel="general")["users"] == ["alice", "bob"]
    finally:
        alice.close()
        bob.close()
        rediscover.set()


def test_ping_timeout_switches_to_a_backup(failover_pair, monkeypatch):
    a, b = failover_pair
    monkeypatch.setattr(client_session, "CLIENT_PING_INTERVAL", 0.05)
    monkeypatch.setattr(client_session, "CLIENT_TIMEOUT", 0.2)
    statuses = []
    alice = ClientSession("alice", on_status=statuses.append)
    try:
        alice.connect(a.me.tcp_addr, backups=(b.me.tcp_addr,))
        old = alice.conn
        on_message = old._on_message

        def drop_pongs(msg, conn):
            if msg["type"] != MsgType.PONG:
                on_message(msg, conn)

        monkeypatch.setattr(old, "_on_message", drop_pongs)

        assert wait_for(lambda: "reconnected to B" in statuses)
        assert "the server stopped answering pings" in statuses
    finally:
        alice.close()


def test_failover_keeps_an_observed_standalone_frontier_when_no_replica_can_match_it(server, monkeypatch):
    a = server
    b = ServerNode("B", ip="127.0.0.1", enable_discovery=False)
    b.start_in_background()
    statuses = []
    alice = ClientSession("alice", on_status=statuses.append)
    try:
        alice.connect(a.me.tcp_addr, backups=(b.me.tcp_addr,))
        alice.request(Op.JOIN, channel="general")
        alice.request(Op.POST, channel="general", text="local-only standalone write")
        observed = alice.vc()
        assert not leq(observed, b.replicator.vc)
        monkeypatch.setattr(client_session, "REQUEST_TIMEOUT", 0.25)
        a.stop()

        assert wait_for(lambda: any("match the session's chat state" in line for line in statuses))
        assert alice.vc() == observed
        assert alice.server["uuid"] == a.me.uuid
        assert not b.clients.sessions
    finally:
        alice.close()
        b.stop()


def test_post_becomes_visible_and_acknowledged_only_after_the_second_copy(failover_pair, monkeypatch):
    a, b = failover_pair
    statuses = []
    alice = ClientSession("alice", on_status=statuses.append)
    sent_to_a = b.env.send_udp
    hold_ack = False

    def delay_ack(dest, msg):
        if hold_ack and dest == a.me and msg["type"] == MsgType.HEARTBEAT:
            return
        sent_to_a(dest, msg)

    monkeypatch.setattr(b.env, "send_udp", delay_ack)
    try:
        alice.connect(a.me.tcp_addr, backups=(b.me.tcp_addr,))
        alice.request(Op.JOIN, channel="general")
        before = alice.vc()
        hold_ack = True
        origin = a.me.uuid
        with ThreadPoolExecutor(max_workers=1) as executor:
            posting = executor.submit(alice.request, Op.POST, channel="general", text="confirmed twice")
            assert wait_for(lambda: b.replicator.vc.get(origin, 0) > before.get(origin, 0))
            assert not posting.done()
            history = alice.request(Op.HISTORY, channel="general")["events"]
            assert all(event["kind"] != Kind.POST for event in history)
            assert alice.vc() == before
            assert not alice.chatlog.thread("general")

            hold_ack = False
            confirmed = posting.result(timeout=4)["id"]
            assert confirmed in alice.chatlog

        a.stop()
        assert wait_for(lambda: "reconnected to B" in statuses, timeout=8)
        history = alice.request(Op.HISTORY, channel="general")["events"]
        assert [event["id"] for event in history if event["kind"] == Kind.POST] == [confirmed]
    finally:
        alice.close()
