"""Logging with node labels, e.g.

    12:01:03.512 [S1 a3f2] election: forwarding candidate 9c1e
"""

from __future__ import annotations

import logging
import sys

FORMAT = "%(asctime)s.%(msecs)03d %(levelname_short)s%(message)s"
DATEFMT = "%H:%M:%S"


class _LevelFilter(logging.Filter):
    """Adds a short level marker, only for warnings and errors."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.levelname_short = "" if record.levelno < logging.WARNING else f"{record.levelname}: "
        return True


def setup_logging(level: str = "INFO", stream=None) -> None:
    handler = logging.StreamHandler(stream or sys.stderr)
    handler.setFormatter(logging.Formatter(FORMAT, DATEFMT))
    handler.addFilter(_LevelFilter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())


class NodeLogger(logging.LoggerAdapter):
    """Prefixes every line with the node label and the component name."""

    def __init__(self, label: str, component: str = "node") -> None:
        super().__init__(logging.getLogger(f"threadchat.{component}"), {})
        self.label = label
        self.component = component

    def process(self, msg, kwargs):
        return f"[{self.label}] {self.component}: {msg}", kwargs

    def child(self, component: str) -> NodeLogger:
        return NodeLogger(self.label, component)
