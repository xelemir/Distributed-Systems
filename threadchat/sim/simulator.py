"""Deterministic discrete-event simulator for protocol components.

The same component code that runs on RealEnv runs here on SimEnv (design
rule 4). Time is virtual, so a test of "3 missed heartbeats" takes
milliseconds, and the same seed always gives the same run.

Per link you can set loss and delay; random delays also reorder datagrams.
TCP stays reliable and FIFO per pair of nodes, as in reality.

    sim = Simulator(seed=1)
    a, b = sim.add_node("S1"), sim.add_node("S2")
    sim.set_link("S1", "S2", drop=0.3, delay=(0.05, 0.5))
    ... register components on a and b ...
    sim.run_for(10.0)
    sim.crash("S2")
"""

from __future__ import annotations

import heapq
import itertools
import random
from typing import Any, Callable

from threadchat.common.config import TCP_CONNECT_TIMEOUT
from threadchat.common.env import Handler, Origin, SendFailure
from threadchat.common.ids import NodeAddr
from threadchat.common.log import NodeLogger
from threadchat.common.loop import TimerHandle
from threadchat.common.messages import decode, encode, encode_datagram

Delay = float | tuple[float, float]


class SimEnv:
    """Env of one simulated node."""

    def __init__(self, sim: Simulator, addr: NodeAddr) -> None:
        self.sim = sim
        self.self_addr = addr
        self.log = NodeLogger(addr.label)
        self.crashed = False
        self._handlers: dict[str, list[Handler]] = {}
        self._closed_callbacks: list[Callable[[Any], None]] = []

    @property
    def name(self) -> str:
        return self.self_addr.name

    # --- Env interface -------------------------------------------------------------

    def on(self, msg_type: str, handler: Handler) -> None:
        self._handlers.setdefault(str(msg_type), []).append(handler)

    def on_conn_closed(self, callback: Callable[[Any], None]) -> None:
        self._closed_callbacks.append(callback)  # no client connections in the simulator

    def send_udp(self, dest: NodeAddr | tuple[str, int], msg: dict) -> None:
        if self.crashed:
            return
        encode_datagram(msg)  # same size limit as on the real network
        target = self.sim.resolve(dest)
        if target is None:
            self.sim.record("lost", self.name, str(dest), msg)
            return
        self.sim.transmit_udp(self, target, msg, "udp")

    def broadcast(self, msg: dict) -> None:
        if self.crashed:
            return
        encode_datagram(msg)
        for target in list(self.sim.nodes.values()):
            self.sim.transmit_udp(self, target, msg, "broadcast")

    def send_tcp(self, dest: NodeAddr, msg: dict, on_fail: SendFailure | None = None) -> None:
        if self.crashed:
            return
        target = self.sim.nodes.get(dest.uuid)
        if target is None or target.crashed:
            self.sim.record("tcp-fail", self.name, dest.name, msg)
            if on_fail is not None:
                self.call_later(TCP_CONNECT_TIMEOUT, on_fail, dest, msg)
            return
        self.sim.transmit_tcp(self, target, msg)

    def forget_peer(self, uuid: str) -> None:
        """The simulator has no open TCP sockets to close."""

    def call_later(self, delay: float, fn: Callable, *args) -> TimerHandle:
        return self.sim.schedule(delay, self._run_if_alive, fn, args)

    def cancel(self, handle: TimerHandle) -> None:
        handle.cancel()

    def now(self) -> float:
        return self.sim.time

    # --- delivery --------------------------------------------------------------------

    def _run_if_alive(self, fn: Callable, args: tuple) -> None:
        if not self.crashed:
            fn(*args)

    def receive(self, msg: dict, origin: Origin) -> None:
        if self.crashed:
            return
        for handler in self._handlers.get(str(msg["type"]), []):
            handler(msg, origin)


class Simulator:
    def __init__(self, seed: int = 0, delay: Delay = (0.005, 0.02), drop: float = 0.0) -> None:
        self.rng = random.Random(seed)
        self.time = 0.0
        self.nodes: dict[str, SimEnv] = {}            # uuid -> env
        self.default_delay = delay
        self.default_drop = drop
        self.trace: list[tuple] = []                  # (time, event, src, dst, msg type)
        self._heap: list[tuple[float, int, TimerHandle]] = []
        self._seq = itertools.count()
        self._links: dict[tuple[str, str], dict] = {}
        self._tcp_last: dict[tuple[str, str], float] = {}

    # --- setup -------------------------------------------------------------------------

    def add_node(self, name: str) -> SimEnv:
        index = len(self.nodes) + 1
        uuid = f"{self.rng.getrandbits(128):032x}"
        addr = NodeAddr(uuid, name, f"10.0.0.{index}", 7000, 8000)
        env = SimEnv(self, addr)
        self.nodes[uuid] = env
        return env

    def node(self, name: str) -> SimEnv:
        return next(env for env in self.nodes.values() if env.name == name)

    def set_link(self, src: str, dst: str, *, drop: float | None = None,
                 delay: Delay | None = None) -> None:
        """Configure the link src -> dst (node names, '*' matches any node)."""
        cfg = self._links.setdefault((src, dst), {})
        if drop is not None:
            cfg["drop"] = drop
        if delay is not None:
            cfg["delay"] = delay

    def set_drop(self, probability: float) -> None:
        self.default_drop = probability

    def crash(self, name: str) -> None:
        env = self.node(name)
        env.crashed = True
        self.trace.append((round(self.time, 6), "crash", name, "", ""))

    # --- running -------------------------------------------------------------------------

    def schedule(self, delay: float, fn: Callable, *args) -> TimerHandle:
        return self.schedule_at(self.time + max(0.0, delay), fn, *args)

    def schedule_at(self, when: float, fn: Callable, *args) -> TimerHandle:
        handle = TimerHandle(when, fn, args)
        heapq.heappush(self._heap, (when, next(self._seq), handle))
        return handle

    def run(self, until: float | None = None, max_events: int = 1_000_000) -> int:
        """Process events until none are left or virtual time passes `until`."""
        count = 0
        while self._heap and count < max_events:
            when, _, handle = self._heap[0]
            if until is not None and when > until:
                break
            heapq.heappop(self._heap)
            if handle.cancelled:
                continue
            self.time = when
            handle.fn(*handle.args)
            count += 1
        if until is not None:
            self.time = max(self.time, until)
        return count

    def run_for(self, seconds: float) -> int:
        return self.run(until=self.time + seconds)

    # --- network model ---------------------------------------------------------------------

    def resolve(self, dest: NodeAddr | tuple[str, int]) -> SimEnv | None:
        if isinstance(dest, NodeAddr):
            return self.nodes.get(dest.uuid)
        ip, port = dest[0], int(dest[1])
        return next((e for e in self.nodes.values()
                     if e.self_addr.ip == ip and e.self_addr.udp_port == port), None)

    def _link(self, src: str, dst: str) -> tuple[float, Delay]:
        drop, delay = self.default_drop, self.default_delay
        for key in (("*", "*"), ("*", dst), (src, "*"), (src, dst)):  # most specific last
            cfg = self._links.get(key, {})
            drop = cfg.get("drop", drop)
            delay = cfg.get("delay", delay)
        return drop, delay

    def _sample(self, delay: Delay) -> float:
        if isinstance(delay, tuple):
            return self.rng.uniform(*delay)
        return float(delay)

    @staticmethod
    def _wire(msg: dict) -> dict:
        """What the receiver gets: a fresh copy, parsed like a real datagram."""
        return decode(encode(msg))

    def record(self, event: str, src: str, dst: str, msg: dict) -> None:
        self.trace.append((round(self.time, 6), event, src, dst, str(msg.get("type"))))

    def transmit_udp(self, src: SimEnv, dst: SimEnv, msg: dict, kind: str) -> None:
        drop, delay = self._link(src.name, dst.name)
        if drop and self.rng.random() < drop:
            self.record("drop", src.name, dst.name, msg)
            return
        self.record("send", src.name, dst.name, msg)
        origin = Origin(kind, src.self_addr.udp_addr)
        self.schedule(self._sample(delay), dst.receive, self._wire(msg), origin)

    def transmit_tcp(self, src: SimEnv, dst: SimEnv, msg: dict) -> None:
        _, delay = self._link(src.name, dst.name)
        pair = (src.name, dst.name)
        # FIFO per connection: never deliver before the previous message on this pair.
        when = max(self.time + self._sample(delay), self._tcp_last.get(pair, 0.0) + 1e-9)
        self._tcp_last[pair] = when
        self.record("send-tcp", src.name, dst.name, msg)
        origin = Origin("tcp", src.self_addr.tcp_addr)
        self.schedule_at(when, dst.receive, self._wire(msg), origin)

    def deliveries(self, msg_type: str | None = None) -> list[tuple]:
        """Trace entries of sent messages, optionally of one type."""
        return [t for t in self.trace
                if t[1] in ("send", "send-tcp") and (msg_type is None or t[4] == msg_type)]
