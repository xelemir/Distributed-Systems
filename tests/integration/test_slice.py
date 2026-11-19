"""End-to-end slice: a real server on loopback with two real client sessions."""

import time

import pytest

from threadchat.client.session import ClientSession, RequestFailed
from threadchat.common.chat import Kind
from threadchat.common.messages import MsgType, Op, make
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


def test_login_rules(server):
    alice, _ = client(server, "alice")
    with pytest.raises(RequestFailed):
        ClientSession("alice").connect(("127.0.0.1", server.me.tcp_port))
    with pytest.raises(RequestFailed):
        ClientSession("two words").connect(("127.0.0.1", server.me.tcp_port))
    alice.close()
