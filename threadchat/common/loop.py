"""The single event loop of a node (design rule 3).

Socket reader threads, the console and timers never touch protocol state.
They only `post` work to this loop, and one thread runs it all in order. So the
view, vector clock, hold-back queue and chat log need no locks.
"""

from __future__ import annotations

import heapq
import itertools
import logging
import queue
import threading
import time
from typing import Any, Callable

Handler = Callable[[dict, Any], None]

log = logging.getLogger("threadchat.loop")


class TimerHandle:
    __slots__ = ("when", "fn", "args", "cancelled")

    def __init__(self, when: float, fn: Callable, args: tuple) -> None:
        self.when = when
        self.fn = fn
        self.args = args
        self.cancelled = False

    def cancel(self) -> None:
        self.cancelled = True


class EventLoop:
    def __init__(self) -> None:
        self._queue: queue.Queue = queue.Queue()
        self._timers: list[tuple[float, int, TimerHandle]] = []
        self._seq = itertools.count()
        self._handlers: dict[str, list[Handler]] = {}
        self._fallback: Handler | None = None
        self._thread_id: int | None = None
        self._running = False

    # --- called from any thread -------------------------------------------------

    def post(self, fn: Callable, *args) -> None:
        """Run fn(*args) on the loop thread."""
        self._queue.put((fn, args))

    def dispatch(self, msg: dict, origin: Any) -> None:
        """Hand a received message to the loop; handlers run on the loop thread."""
        self.post(self._dispatch, msg, origin)

    def call_later(self, delay: float, fn: Callable, *args) -> TimerHandle:
        handle = TimerHandle(self.now() + max(0.0, delay), fn, args)
        if threading.get_ident() == self._thread_id:
            self._push(handle)
        else:
            self.post(self._push, handle)
        return handle

    def stop(self) -> None:
        self.post(self._stop)

    # --- registration (before or on the loop thread) ------------------------------

    def on(self, msg_type: str, handler: Handler) -> None:
        self._handlers.setdefault(str(msg_type), []).append(handler)

    def on_unhandled(self, handler: Handler) -> None:
        self._fallback = handler

    @staticmethod
    def now() -> float:
        return time.monotonic()

    # --- the loop ------------------------------------------------------------------

    def run(self) -> None:
        """Run until stop(). Blocks the calling thread."""
        self._thread_id = threading.get_ident()
        self._running = True
        while self._running:
            self._run_due_timers()
            timeout = None
            if self._timers:
                timeout = max(0.0, self._timers[0][0] - self.now())
            try:
                fn, args = self._queue.get(timeout=timeout)
            except queue.Empty:
                continue
            self._call(fn, args)

    def start_thread(self, name: str = "event-loop") -> threading.Thread:
        thread = threading.Thread(target=self.run, name=name, daemon=True)
        thread.start()
        return thread

    def _run_due_timers(self) -> None:
        now = self.now()
        while self._timers and self._timers[0][0] <= now:
            _, _, handle = heapq.heappop(self._timers)
            if not handle.cancelled:
                self._call(handle.fn, handle.args)

    def _push(self, handle: TimerHandle) -> None:
        heapq.heappush(self._timers, (handle.when, next(self._seq), handle))

    def _dispatch(self, msg: dict, origin: Any) -> None:
        handlers = self._handlers.get(str(msg.get("type")))
        if handlers:
            for handler in handlers:  # one failing component must not starve the others
                self._call(handler, (msg, origin))
        elif self._fallback is not None:
            self._fallback(msg, origin)

    def _call(self, fn: Callable, args: tuple) -> None:
        try:
            fn(*args)
        except Exception:  # a bug in one handler must not kill the node
            log.exception("error in event handler %s", getattr(fn, "__qualname__", fn))

    def _stop(self) -> None:
        self._running = False
