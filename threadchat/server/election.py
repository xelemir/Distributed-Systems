"""LeLann-Chang-Roberts (LCR) leader election (lecture 12, pp. 5–6).

LCR assumes a fixed ring without crashes and FIFO links. ThreadChat uses the
UUID order of an installed GroupView and TCP links. View versions and numbered
attempts isolate retries and elections after a ring change.
"""

from __future__ import annotations

from collections.abc import Callable

from threadchat.common.config import TCP_CONNECT_TIMEOUT
from threadchat.common.env import Env, Origin
from threadchat.common.ids import short
from threadchat.common.loop import TimerHandle
from threadchat.common.messages import MsgType, make
from threadchat.common.view import GroupView


class LcrElection:
    def __init__(self, env: Env, on_elected: Callable[[str], None]) -> None:
        self.env = env
        self.me = env.self_addr.uuid
        self.log = env.log.child("election")
        self._on_elected = on_elected
        self._view = GroupView.initial(env.self_addr)
        self._timer: TimerHandle | None = None
        self.round = 0
        self.participant = False
        self.leader: str | None = None
        env.on(MsgType.ELECTION, self._on_candidate)
        env.on(MsgType.ELECTED, self._on_result)

    # --- entry points for membership ---------------------------------------------------------

    def install(self, view: GroupView) -> bool:
        """Install a newer ring. Its members must agree on it before starting a vote."""
        if view.version <= self._view.version:
            return False
        if not view.contains(self.me):
            raise ValueError("an election ring must include this server")
        self._cancel_timeout()
        self._view = view
        self.round = 0
        self.participant = False
        self.leader = view.leader
        return True

    def start(self) -> None:
        """Start LCR on the installed ring. Concurrent initiators share the same round."""
        if self._timer is not None:
            return
        self._begin(self.round + 1)
        self.log.info("start LCR on view v%d, round %d", self._view.version, self.round)
        if len(self._view) == 1:
            self._finish(self.me)  # the token returns immediately in a one-node ring
        else:
            self._nominate_self()

    # --- LCR message handlers ----------------------------------------------------------------

    def _on_candidate(self, msg: dict, origin: Origin) -> None:
        candidate = self._accept(msg, origin, "candidate")
        if candidate is None:
            return
        if candidate > self.me:
            self._send(MsgType.ELECTION, "candidate", candidate)
        if candidate == self.me:
            self._send(MsgType.ELECTED, "leader", self.me)
            self._finish(self.me)
            return
        # Lecture 12 uses OR here: an idle node may also send its own ID.
        if candidate < self.me or not self.participant:
            self._nominate_self()

    def _on_result(self, msg: dict, origin: Origin) -> None:
        leader = self._accept(msg, origin, "leader")
        if leader is None or leader == self.me:
            return  # the winner stops the announcement when it comes back
        self._send(MsgType.ELECTED, "leader", leader)
        self._finish(leader)

    # --- view and round bookkeeping ----------------------------------------------------------

    def _accept(self, msg: dict, origin: Origin, field: str) -> str | None:
        if origin.kind != "tcp" or msg.get("view") != self._view.version:
            return None
        sender = msg.get("src")
        if not isinstance(sender, str) or not self._view.contains(sender):
            return None
        successor = self._view.successor(sender)
        if successor is None or successor.uuid != self.me:
            return None
        round_ = msg.get("round")
        candidate = msg.get(field)
        if (type(round_) is not int or round_ < max(1, self.round)
                or not isinstance(candidate, str) or not self._view.contains(candidate)):
            return None
        if round_ > self.round:
            self._begin(round_)
        return candidate if self.leader is None else None

    def _begin(self, round_: int) -> None:
        self._cancel_timeout()
        self.round = round_
        self.participant = False
        self.leader = None
        # ThreadChat timeout: budget one connect timeout per hop for each of the two ring trips.
        timeout = 2 * len(self._view) * TCP_CONNECT_TIMEOUT
        self._timer = self.env.call_later(timeout, self._retry)

    def _retry(self) -> None:
        self._timer = None
        self.log.warning("LCR round %d timed out on view v%d", self.round, self._view.version)
        self.start()

    def _cancel_timeout(self) -> None:
        if self._timer is not None:
            self.env.cancel(self._timer)
            self._timer = None

    def _nominate_self(self) -> None:
        self.participant = True
        self._send(MsgType.ELECTION, "candidate", self.me)

    def _send(self, kind: MsgType, field: str, uuid: str) -> None:
        successor = self._view.successor(self.me)
        if successor is not None:
            msg = make(kind, self.me, view=self._view.version, round=self.round, **{field: uuid})
            self.log.debug("%s %s to %s (v%d, round %d)", kind, short(uuid),
                           successor.label, self._view.version, self.round)
            self.env.send_tcp(successor, msg)

    def _finish(self, leader: str) -> None:
        self._cancel_timeout()
        self.participant = False
        self.leader = leader
        self.log.info("LCR elected %s (v%d, round %d)", short(leader), self._view.version, self.round)
        self._on_elected(leader)
