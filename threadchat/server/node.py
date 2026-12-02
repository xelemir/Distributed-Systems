"""A ThreadChat server: wires the environment and the protocol components together.

Membership handles discovery, joins, failure detection and LCR on the group view.
The causal replicator publishes confirmed events to the chat log and local clients.
"""

from __future__ import annotations

import os

from threadchat.common.chat import ChatEvent, ChatLog
from threadchat.common.config import DISCOVERY_PORT
from threadchat.common.env import Origin, RealEnv
from threadchat.common.faults import FaultInjector
from threadchat.common.ids import short
from threadchat.common.view import GroupView

from .client_handler import ClientHandler
from .console import Console
from .membership import Membership
from .replicator import CausalReplicator


class ServerNode:
    def __init__(self, name: str, *, ip: str | None = None, bcast: str | None = None,
                 tcp_port: int = 0, faults: FaultInjector | None = None,
                 enable_discovery: bool = True, bootstrap: bool = False,
                 discovery_port: int = DISCOVERY_PORT) -> None:
        self.env = RealEnv(name, ip=ip, bcast=bcast, tcp_port=tcp_port, faults=faults,
                           enable_discovery=enable_discovery, discovery_port=discovery_port)
        self.me = self.env.self_addr
        self.log = self.env.log
        self.bootstrap = bootstrap
        self.membership = Membership(self.env, enable_discovery=enable_discovery,
                                     delivered_clock=lambda: self.replicator.vc,
                                     copied_clock=lambda: self.replicator.copied_vc,
                                     visible_clock=lambda: self.replicator.visible_vc,
                                     on_view_change=lambda view: self.replicator.view_changed(view),
                                     export_snapshot=lambda: self.replicator.export_snapshot(),
                                     install_snapshot=lambda vc, records: self.replicator.install_snapshot(vc, records))
        self.discovery = self.membership.discovery
        self.election = self.membership.election
        self.chatlog = ChatLog()
        self.replicator = CausalReplicator(self.env, lambda: self.view)
        self.clients = ClientHandler(self.env, self.chatlog, self.replicator,
                                     get_view=lambda: self.view,
                                     serves_clients=lambda: self.membership.serves_clients)
        self.replicator.on_visible(self._on_visible)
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
        self.env.post(self.membership.start, self.bootstrap)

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

    @property
    def view(self) -> GroupView:
        return self.membership.view

    def install_view(self, view: GroupView) -> None:
        """Install the view supplied by membership before calling election.start()."""
        self.membership.install_view(view)

    def _on_visible(self, event: ChatEvent) -> None:
        if self.chatlog.apply(event):
            self.clients.push(event)
        self.clients.confirm_write(event.id)
        self.clients.retry_parked()
        self.membership.check_join_ready()

    def _on_unhandled(self, msg: dict, origin: Origin) -> None:
        if msg.get("src") == self.me.uuid:
            return  # our own broadcast coming back
        self.log.debug("no handler yet for %s from %s (%s)", msg.get("type"),
                       short(str(msg.get("src"))), origin.kind)

    # --- debug console -----------------------------------------------------------------------

    def _register_console_commands(self) -> None:
        c = self.console
        c.register("status", self._cmd_status, "node identity, view, suspects, clients, hold-back, faults")
        c.register("drop", self._cmd_drop, "drop <0..1>: drop that share of outgoing datagrams")
        c.register("delay", self._cmd_delay, "delay <name|uuid> <ms>: delay datagrams to one peer (0 = off)")
        c.register("nofaults", self._cmd_nofaults, "clear all injected faults")
        c.register("log", self._cmd_log, "print the chat log (event count and last events)")
        c.register("crash", self._cmd_crash, "hard crash: exit immediately, no goodbye messages")
        c.register("quit", self._cmd_quit, "stop this server cleanly")

    def _cmd_status(self, args: list[str]) -> str:
        users = ", ".join(s.username for s in self.clients.sessions.values()) or "none"
        members = ", ".join(m.label for m in self.view.members)
        peers = ", ".join(p.label for p in self.discovery.peers) if self.discovery else ""
        suspected = self.membership.detector.suspects
        suspects = ", ".join(m.label for m in self.view.members if m.uuid in suspected)
        return (f"{self.me.label}  ip {self.me.ip} tcp {self.me.tcp_port} udp {self.me.udp_port}\n"
                f"discovered: {peers or 'none'}\n"
                f"view v{self.view.version}: [{members}] leader {short(self.view.leader)}\n"
                f"suspects: {suspects or 'none'}\n"
                f"election round: {self.election.round}\n"
                f"clients: {users}\n"
                f"vc: {{{', '.join(f'{short(k)}: {v}' for k, v in self.replicator.vc.items())}}}\n"
                f"hold-back: {self.replicator.pending_count}\n"
                f"waiting for replica confirmation: {self.replicator.unconfirmed_count}\n"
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
