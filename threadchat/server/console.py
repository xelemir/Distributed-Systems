"""Debug console on the server's stdin (used live in the demo).

Lines typed into the server terminal run as commands on the event loop, so
they can read and change protocol state safely. Tracks register their own
commands, e.g. `view`, `vc`, `holdback`.
"""

from __future__ import annotations

import sys
import threading
from typing import Callable

CommandFn = Callable[[list[str]], str | None]


class Console:
    def __init__(self, post: Callable) -> None:
        self._post = post  # runs a function on the event loop
        self._commands: dict[str, tuple[CommandFn, str]] = {}
        self.register("help", self._help, "list commands")

    def register(self, name: str, fn: CommandFn, help_text: str) -> None:
        self._commands[name] = (fn, help_text)

    def start(self) -> None:
        threading.Thread(target=self._read_stdin, name="console", daemon=True).start()

    def _read_stdin(self) -> None:
        for line in sys.stdin:  # ends quietly at EOF (no terminal attached)
            if line.strip():
                self._post(self.execute, line)

    def execute(self, line: str) -> None:
        name, *args = line.split()
        entry = self._commands.get(name)
        if entry is None:
            print(f"unknown command {name!r}, try 'help'", flush=True)
            return
        try:
            output = entry[0](args)
        except (ValueError, IndexError) as exc:
            output = f"usage error: {exc}"
        if output:
            print(output, flush=True)

    def _help(self, args: list[str]) -> str:
        width = max(len(n) for n in self._commands)
        return "\n".join(f"  {n.ljust(width)}  {h}" for n, (_, h) in sorted(self._commands.items()))
