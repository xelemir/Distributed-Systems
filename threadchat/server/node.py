"""A ThreadChat server: wires the environment and the protocol components together.

Step 1 has the client handler and a LocalReplicator. The tracks add their
components here:
  A  discovery + group view + state transfer   (uses self.view, HELLO/WELCOME/VIEW/DISCOVER)
  B  election + failure detector               (ELECTION/ELECTED, HEARTBEAT)
  C  CausalReplicator replaces LocalReplicator (MCAST/NACK)
"""

from __future__ import annotations

import os

from threadchat.common.chat import ChatEvent, ChatLog
from threadchat.common.env import Origin, RealEnv
from threadchat.common.faults import FaultInjector
from threadchat.common.ids import short
from threadchat.common.view import GroupView

from .client_handler import ClientHandler
from .console import Console
from .replicator import LocalReplicator


class ServerNode:
    def __init__(self, name: str, *, ip: str | None = None, bcast: str | None = None,
                 tcp_port: int = 0, faults: FaultInjector | None = None,
                 enable_discovery: bool = True) -> None:
        self.env = RealEnv(name, ip=ip, bcast=bcast, tcp_port=tcp_port, faults=faults,
                           enable_discovery=enable_discovery)
        self.me = self.env.self_addr
        self.log = self.env.log
        self.view = GroupView.initial(self.me)  # maintained by track A
        self.chatlog = ChatLog()
        self.replicator = LocalReplicator(self.me.uuid)
        self.clients = ClientHandler(self.env, self.chatlog, self.replicator)
        self.replicator.on_deliver(self._on_deliver)
        self.env.loop.on_unhandled(self._on_unhandled)
        self.console = Console(self.env.post)
        self._register_console_commands()

    # --- lifecycle ------------------------------------------------------------------------

    def start(self) -> None:
        """Start sockets; the loop runs in run() or start_in_background()."""
        self.env.start()
        bcast_ip, bcast_port = self.env.bcast_addr
        self.log.info("up: ip %s, tcp %d, udp %d, broadcast %s:%d%s",
                      self.me.ip, self.me.tcp_port, self.me.udp_port, bcast_ip, bcast_port,
                      "" if self.env.discovery else " (discovery socket off)")
        self.log.info("faults: %s", self.env.faults.describe())

    def run(self) -> None:
        """Run in the foreground with the stdin console until Ctrl-C or 'quit'."""
        self.start()
        self.console.start()
        try:
            self.env.run()
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def start_in_background(self) -> None:
        """For tests: sockets plus loop thread, no console."""
        self.start()
        self.env.start_loop_thread()

    def stop(self) -> None:
        self.env.stop()

    # --- event plumbing (loop thread) -----------------------------------------------------------

    def _on_deliver(self, event: ChatEvent) -> None:
        if self.chatlog.apply(event):
            self.clients.push(event)
        self.clients.retry_parked()

    def _on_unhandled(self, msg: dict, origin: Origin) -> None:
        if msg.get("src") == self.me.uuid:
            return  # our own broadcast coming back
        self.log.debug("no handler yet for %s from %s (%s)", msg.get("type"),
                       short(str(msg.get("src"))), origin.kind)

    # --- debug console -----------------------------------------------------------------------

    def _register_console_commands(self) -> None:
        c = self.console
        c.register("status", self._cmd_status, "node identity, view, clients, faults")
        c.register("drop", self._cmd_drop, "drop <0..1>: drop that share of outgoing datagrams")
        c.register("delay", self._cmd_delay, "delay <name|uuid> <ms>: delay datagrams to one peer (0 = off)")
        c.register("nofaults", self._cmd_nofaults, "clear all injected faults")
        c.register("log", self._cmd_log, "print the chat log (event count and last events)")
        c.register("crash", self._cmd_crash, "hard crash: exit immediately, no goodbye messages")
        c.register("quit", self._cmd_quit, "stop this server cleanly")

    def _cmd_status(self, args: list[str]) -> str:
        users = ", ".join(s.username for s in self.clients.sessions.values()) or "none"
        members = ", ".join(m.label for m in self.view.members)
        return (f"{self.me.label}  ip {self.me.ip} tcp {self.me.tcp_port} udp {self.me.udp_port}\n"
                f"view v{self.view.version}: [{members}] leader {short(self.view.leader)}\n"
                f"clients: {users}\n"
                f"vc: {{{', '.join(f'{short(k)}: {v}' for k, v in self.replicator.vc.items())}}}\n"
                f"faults: {self.env.faults.describe()}")

    def _cmd_drop(self, args: list[str]) -> str:
        self.env.faults.set_drop(float(args[0]))
        return f"faults: {self.env.faults.describe()}"

    def _cmd_delay(self, args: list[str]) -> str:
        self.env.faults.set_delay(args[0], int(args[1]) / 1000.0)
        return f"faults: {self.env.faults.describe()}"

    def _cmd_nofaults(self, args: list[str]) -> str:
        self.env.faults.clear()
        return f"faults: {self.env.faults.describe()}"

    def _cmd_log(self, args: list[str]) -> str:
        last = self.chatlog.events[-10:]
        lines = [f"{len(self.chatlog)} events; last {len(last)}:"]
        lines += [f"  {short(e.id, 6)} {e.kind:<7} {e.author:<10} {e.channel or ''} {e.text or ''}"
                  for e in last]
        return "\n".join(lines)

    def _cmd_crash(self, args: list[str]) -> None:
        self.log.warning("CRASH requested from console")
        os._exit(1)

    def _cmd_quit(self, args: list[str]) -> None:
        self.env.loop.stop()
