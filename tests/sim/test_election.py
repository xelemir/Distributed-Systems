from threadchat.common.config import TCP_CONNECT_TIMEOUT
from threadchat.common.messages import MsgType, make
from threadchat.common.view import GroupView
from threadchat.server.election import LcrElection
from threadchat.sim.simulator import Simulator


def ring():
    sim = Simulator(delay=0.01)
    nodes = sorted((sim.add_node(name) for name in ("A", "B", "C")), key=lambda env: env.self_addr)
    view = GroupView(1, tuple(env.self_addr for env in nodes))
    results = [[], [], []]
    elections = [LcrElection(env, result.append) for env, result in zip(nodes, results)]
    for election in elections:
        election.install(view)
    return sim, nodes, view, elections, results


def test_lcr_started_by_lowest_id_announces_the_highest_once_around_the_ring():
    sim, (low, middle, high), _, elections, results = ring()
    elections[0].start()
    sim.run_for(1)

    assert results == [[high.self_addr.uuid]] * 3
    assert [(src, dst) for _, _, src, dst, _ in sim.deliveries(MsgType.ELECTED)] == [
        (high.name, low.name), (low.name, middle.name), (middle.name, high.name),
    ]


def test_lcr_idle_node_forwards_higher_id_and_nominates_itself():
    sim, (low, middle, high), _, elections, results = ring()
    received = []
    middle.on(MsgType.ELECTION, lambda msg, origin: received.append(msg["candidate"]))
    elections[2].start()
    sim.run_for(1)

    assert received[:2] == [high.self_addr.uuid, low.self_addr.uuid]
    assert results == [[high.self_addr.uuid]] * 3


def test_lcr_simultaneous_initiators_share_a_round():
    sim, nodes, _, elections, results = ring()
    for election in elections:
        election.start()
    sim.run_for(1)

    assert results == [[nodes[-1].self_addr.uuid]] * 3
    assert [election.round for election in elections] == [1, 1, 1]


def test_lcr_retries_after_timeout_and_ignores_result_from_the_old_round():
    sim, (low, middle, high), view, elections, results = ring()
    timeout = 2 * len(view) * TCP_CONNECT_TIMEOUT
    sim.set_link(low.name, middle.name, delay=timeout + 1)
    elections[0].start()
    sim.run_for(1)
    sim.set_link(low.name, middle.name, delay=0.01)
    sim.run_for(timeout - 0.9)  # the timeout has fired, the original token is still in flight
    assert elections[0].round == 2

    high.send_tcp(low.self_addr, make(MsgType.ELECTED, high.self_addr.uuid, view.version,
                                     round=1, leader=middle.self_addr.uuid))
    sim.run_for(0.5)
    assert not results[0]
    sim.run_for(2)
    assert all(election.leader == high.self_addr.uuid for election in elections)
    assert results[0] == [high.self_addr.uuid]


def test_lcr_restarts_on_a_repaired_view_and_ignores_result_from_the_old_view():
    sim, (low, middle, high), view, elections, results = ring()
    elections[0].start()
    sim.crash(middle.name)

    repaired = view.without_member(middle.self_addr.uuid)
    for election in (elections[0], elections[2]):
        election.install(repaired)
    high.send_tcp(low.self_addr, make(MsgType.ELECTED, high.self_addr.uuid, view.version,
                                     round=1, leader=middle.self_addr.uuid))
    elections[0].start()
    sim.run_for(1)

    assert results == [[high.self_addr.uuid], [], [high.self_addr.uuid]]


def test_one_server_elects_itself():
    sim = Simulator()
    node = sim.add_node("A")
    results = []
    election = LcrElection(node, results.append)
    election.start()
    sim.run_for(10)

    assert results == [node.self_addr.uuid]
    assert not sim.deliveries(MsgType.ELECTION)
