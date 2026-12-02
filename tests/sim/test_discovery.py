from threadchat.common.config import DISCOVERY_ATTEMPTS, DISCOVERY_INTERVAL
from threadchat.common.ids import NodeAddr
from threadchat.common.messages import MsgType, make
from threadchat.server.discovery import ServerDiscovery
from threadchat.server.membership import Membership
from threadchat.sim.simulator import Simulator


def test_late_server_finds_all_peers_despite_a_lost_reply():
    sim = Simulator()
    a, b = sim.add_node("A"), sim.add_node("B")
    discovery_a, discovery_b = ServerDiscovery(a), ServerDiscovery(b)
    discovery_a.start()
    discovery_b.start()
    sim.run_for(DISCOVERY_ATTEMPTS * DISCOVERY_INTERVAL)

    c = sim.add_node("C")
    discovery_c = ServerDiscovery(c)
    sim.set_link("B", "C", drop=1.0)
    discovery_c.start()
    sim.run_for(DISCOVERY_INTERVAL / 2)
    assert discovery_c.peers == (a.self_addr,)

    sim.set_link("B", "C", drop=0.0)
    sim.run_for(DISCOVERY_ATTEMPTS * DISCOVERY_INTERVAL)
    # Repeated announcements should neither duplicate peers nor discover oneself.
    for env, discovery in ((a, discovery_a), (b, discovery_b), (c, discovery_c)):
        assert discovery.peers == tuple(sorted(p.self_addr for p in (a, b, c) if p is not env))


def test_concurrent_start_after_lost_announcements():
    sim = Simulator(drop=1.0)
    nodes = [sim.add_node(name) for name in ("A", "B", "C")]
    components = [ServerDiscovery(env) for env in nodes]
    for discovery in components:
        discovery.start()
    sim.run_for(DISCOVERY_INTERVAL / 2)
    assert all(not discovery.peers for discovery in components)

    sim.set_drop(0.0)
    sim.run_for(DISCOVERY_ATTEMPTS * DISCOVERY_INTERVAL)
    for env, discovery in zip(nodes, components):
        assert discovery.peers == tuple(sorted(p.self_addr for p in nodes if p is not env))


def test_only_the_leader_assigns_clients_and_repeated_lookups_keep_the_assignment():
    sim = Simulator(delay=0.01)
    a, b = sim.add_node("A"), sim.add_node("B")
    first, second = Membership(a), Membership(b)
    first.start(bootstrap=True)
    second.start()
    sim.run_for(1)
    assert first.view == second.view
    assert len(first.view) == 2 and first.view.leader is not None

    client = sim.add_node("client")
    replies = []
    client.on(MsgType.DISCOVER_REPLY, lambda msg, origin: replies.append(msg))
    for lookup in ("0" * 32, "0" * 32, "0" * 31 + "1"):
        client.broadcast(make(MsgType.DISCOVER, lookup, reply_to=list(client.self_addr.udp_addr)))
        sim.run_for(0.1)

    assert len(replies) == 3
    assert all(reply["src"] == first.view.leader for reply in replies)
    low, high = first.view.members
    assert [NodeAddr.from_dict(reply["assigned"]) for reply in replies] == [low, low, high]
    assert replies[0]["servers"] == [high.to_dict()]
    assert replies[1] == replies[0]
