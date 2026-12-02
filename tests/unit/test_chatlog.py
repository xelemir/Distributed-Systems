from threadchat.common.chat import ChatEvent, ChatLog, Kind


def ev(id_, kind, author="alice", channel=None, target=None, text=None, server="s1"):
    return ChatEvent(id_, kind, author, server, 1700000000.0, channel, target, text)


def make_log():
    log = ChatLog()
    log.apply(ev("q1", Kind.POST, channel="general", text="question?"))
    log.apply(ev("r1", Kind.REPLY, author="bob", channel="general", target="q1", text="answer"))
    log.apply(ev("r2", Kind.REPLY, channel="general", target="r1", text="thanks"))
    log.apply(ev("p2", Kind.POST, author="bob", channel="general", text="other topic"))
    return log


def test_threads_nest_in_display_order():
    log = make_log()
    assert [(m.id, m.depth) for m in log.thread("general")] == [
        ("q1", 0), ("r1", 1), ("r2", 2), ("p2", 0)]
    assert log.messages["r1"].parent == "q1"


def test_duplicates_are_dropped():
    log = make_log()
    before = len(log)
    assert not log.apply(ev("q1", Kind.POST, channel="general", text="question?"))
    assert len(log) == before


def test_only_author_may_edit_or_delete():
    log = make_log()
    bad_edit = ev("e1", Kind.EDIT, author="bob", channel="general", target="q1", text="hacked")
    assert log.check(bad_edit) is not None
    assert not log.apply(bad_edit)
    assert log.messages["q1"].text == "question?"

    assert log.apply(ev("e2", Kind.EDIT, channel="general", target="q1", text="better question?"))
    assert log.messages["q1"].edited and log.messages["q1"].text == "better question?"
    assert log.apply(ev("d1", Kind.DELETE, channel="general", target="q1"))
    assert log.messages["q1"].deleted
    # no replies to deleted messages
    assert log.check(ev("r9", Kind.REPLY, author="bob", target="q1", text="hi")) is not None


def test_reply_to_unknown_message_is_rejected():
    log = ChatLog()
    assert log.check(ev("r1", Kind.REPLY, target="missing", text="hi")) is not None


def test_concurrent_reply_and_delete_keep_the_same_thread():
    post = ev("p", Kind.POST, channel="general", text="question")
    reply = ev("r", Kind.REPLY, author="bob", target="p", text="answer", server="s2")
    delete = ev("d", Kind.DELETE, target="p")

    for order in ((reply, delete), (delete, reply)):
        log = ChatLog()
        for event in (post, *order):
            assert log.apply(event)
        assert [(m.id, m.deleted, m.parent) for m in log.thread("general")] == [
            ("p", True, None), ("r", False, "p"),
        ]


def test_reactions_are_sets():
    log = make_log()
    log.apply(ev("x1", Kind.REACT, author="bob", target="q1", text="👍"))
    log.apply(ev("x2", Kind.REACT, author="carol", target="q1", text="👍"))
    log.apply(ev("x3", Kind.REACT, author="bob", target="q1", text="👍"))
    assert log.messages["q1"].reactions == {"👍": {"bob", "carol"}}


def test_presence_and_channels():
    log = ChatLog()
    log.apply(ev("o1", Kind.ONLINE, author="alice", server="s1"))
    log.apply(ev("j1", Kind.JOIN, author="alice", channel="general"))
    log.apply(ev("o2", Kind.ONLINE, author="bob", server="s2"))
    assert log.who() == ["alice", "bob"]
    assert log.who("general") == ["alice"]
    # alice fails over to s2; the late OFFLINE from s1 must not log her out
    log.apply(ev("o3", Kind.ONLINE, author="alice", server="s2"))
    log.apply(ev("f1", Kind.OFFLINE, author="alice", server="s1"))
    assert "alice" in log.who()
    log.apply(ev("f2", Kind.OFFLINE, author="alice", server="s2"))
    log.apply(ev("f3", Kind.OFFLINE, author="bob", server="s2"))
    assert log.who() == []


def test_presence_from_a_departed_server_does_not_hide_a_reconnected_user():
    log = ChatLog()
    log.apply(ev("o1", Kind.ONLINE, server="s1"))
    log.apply(ev("j1", Kind.JOIN, channel="general", server="s1"))
    assert log.who("general", servers=("s1", "s2")) == ["alice"]
    assert log.who("general", servers=("s2",)) == []

    log.apply(ev("o2", Kind.ONLINE, server="s2"))
    log.apply(ev("o3", Kind.ONLINE, server="s1"))
    log.apply(ev("o4", Kind.ONLINE, author="bob", server="s1"))
    assert log.who(servers=("s2",)) == ["alice"]
    log.apply(ev("f1", Kind.OFFLINE, server="s1"))
    assert log.who("general", servers=("s2",)) == ["alice"]

    # Replaying the full history on a joining replica gives the same answer.
    restored = ChatLog.from_list(log.to_list())
    assert restored.who(servers=("s2",)) == ["alice"]


def test_snapshot_roundtrip_and_prefix_resolve():
    log = make_log()
    copy = ChatLog.from_list(log.to_list())
    assert [m.id for m in copy.thread("general")] == [m.id for m in log.thread("general")]
    assert log.resolve("r") == ["r1", "r2"]
    assert log.resolve("q") == ["q1"]
