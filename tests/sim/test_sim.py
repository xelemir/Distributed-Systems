"""The simulator, and design rule 4: one component runs unchanged on SimEnv and RealEnv."""

import time

from threadchat.sim.simulator import Simulator
from threadchat.common.env import RealEnv
from threadchat.common.messages import MsgType, make


class Pinger:
    """Toy component: pings a peer over UDP every 0.1 s and counts the answers."""

    def __init__(self, env, peer, count=10):
        self.env, self.peer, self.left = env, peer, count
        self.pongs = []
        env.on(MsgType.PONG, lambda msg, origin: self.pongs.append(env.now()))
        env.call_later(0.0, self._tick)

    def _tick(self):
        if self.left:
            self.left -= 1
            self.env.send_udp(self.peer, make(MsgType.PING, self.env.self_addr.uuid))
            self.env.call_later(0.1, self._tick)


class Ponger:
    def __init__(self, env):
        env.on(MsgType.PING, lambda msg, origin: env.send_udp(
            origin.addr, make(MsgType.PONG, env.self_addr.uuid)))


def ping_pong_sim(seed=1, drop=0.0):
    sim = Simulator(seed=seed, drop=drop)
    a, b = sim.add_node("A"), sim.add_node("B")
    pinger = Pinger(a, b.self_addr)
    Ponger(b)
    return sim, pinger


def test_toy_component_in_simulator():
    sim, pinger = ping_pong_sim()
    sim.run_for(5)
    assert len(pinger.pongs) == 10


def test_same_seed_same_trace():
    traces = []
    for _ in range(2):
        sim, _ = ping_pong_sim(seed=7, drop=0.3)
        sim.run_for(5)
        traces.append(sim.trace)
    assert traces[0] == traces[1]
    other, _ = ping_pong_sim(seed=8, drop=0.3)
    other.run_for(5)
    assert other.trace != traces[0]


def test_drop_and_delay():
    sim, pinger = ping_pong_sim(drop=1.0)
    sim.run_for(5)
    assert pinger.pongs == []

    sim, pinger = ping_pong_sim()
    sim.set_link("A", "B", delay=0.5)
    sim.set_link("B", "A", delay=0.5)
    sim.run_for(5)
    assert len(pinger.pongs) == 10 and pinger.pongs[0] >= 1.0


def test_crash_stops_a_node():
    sim, pinger = ping_pong_sim()
    sim.run_for(0.35)
    sim.crash("B")
    received = len(pinger.pongs)
    sim.run_for(5)
    assert 0 < received == len(pinger.pongs)


def test_tcp_is_reliable_and_fifo_even_with_jitter():
    sim = Simulator(seed=3, drop=0.9, delay=(0.0, 1.0))
    a, b = sim.add_node("A"), sim.add_node("B")
    got = []
    b.on(MsgType.ELECTION, lambda msg, origin: got.append(msg["n"]))
    for n in range(50):
        a.send_tcp(b.self_addr, make(MsgType.ELECTION, a.self_addr.uuid, n=n))
    sim.run_for(10)
    assert got == list(range(50))


def test_tcp_to_crashed_node_reports_failure():
    sim = Simulator()
    a, b = sim.add_node("A"), sim.add_node("B")
    sim.crash("B")
    failed = []
    a.send_tcp(b.self_addr, make(MsgType.ELECTION, "x"), on_fail=lambda dest, msg: failed.append(dest.name))
    sim.run_for(5)
    assert failed == ["B"]


def test_broadcast_reaches_everyone_including_sender():
    sim = Simulator()
    nodes = [sim.add_node(f"S{i}") for i in range(3)]
    heard = []
    for n in nodes:
        n.on(MsgType.HELLO, lambda msg, origin, n=n: heard.append(n.name))
    nodes[0].broadcast(make(MsgType.HELLO, nodes[0].self_addr.uuid))
    sim.run_for(1)
    assert sorted(heard) == ["S0", "S1", "S2"]


def test_same_toy_component_on_real_sockets():
    a = RealEnv("A", ip="127.0.0.1", enable_discovery=False)
    b = RealEnv("B", ip="127.0.0.1", enable_discovery=False)
    pinger = Pinger(a, b.self_addr, count=5)
    Ponger(b)
    for env in (a, b):
        env.start()
        env.start_loop_thread()
    try:
        deadline = time.monotonic() + 3
        while len(pinger.pongs) < 5 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert len(pinger.pongs) == 5
    finally:
        a.stop()
        b.stop()
