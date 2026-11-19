"""Turning chat state into terminal lines: indented threads, short IDs, HH:MM times."""

from __future__ import annotations

import time

from threadchat.common.chat import ChatEvent, ChatLog, Kind, Message

SHORT_ID = 6
INDENT = "    "


def short_id(ident: str | None) -> str:
    return (ident or "?")[:SHORT_ID]


def hhmm(ts: float) -> str:
    return time.strftime("%H:%M", time.localtime(ts))


def reactions(msg: Message) -> str:
    if not msg.reactions:
        return ""
    parts = [f"{emoji}{len(users) if len(users) > 1 else ''}"
             for emoji, users in sorted(msg.reactions.items())]
    return "   " + " ".join(parts)


def message_line(msg: Message) -> str:
    indent = INDENT * msg.depth + ("↳ " if msg.depth else "")
    if msg.deleted:
        text = "[deleted]"
    else:
        text = (msg.text or "") + (" (edited)" if msg.edited else "")
    return f"{indent}[{short_id(msg.id)}] {hhmm(msg.ts)} {msg.author}: {text}{reactions(msg)}"


def thread_lines(log: ChatLog, channel: str) -> list[str]:
    messages = log.thread(channel)
    if not messages:
        return [f"  (no messages in #{channel} yet)"]
    return [message_line(m) for m in messages]


def event_line(ev: ChatEvent, log: ChatLog, current_channel: str | None) -> str | None:
    """One line for a live event. Events from other channels get a #channel tag."""
    tag = f"#{ev.channel} " if ev.channel and ev.channel != current_channel else ""
    if ev.kind in (Kind.POST, Kind.REPLY):
        msg = log.messages.get(ev.id)
        if msg is None:
            return None
        line = message_line(msg)
        if ev.kind == Kind.REPLY:
            parent = log.messages.get(ev.target or "")
            if parent is not None and parent.text:
                snippet = parent.text if len(parent.text) <= 30 else parent.text[:29] + "…"
                line += f"   (re {parent.author}: {snippet})"
        return tag + line
    target = f"[{short_id(ev.target)}]"
    if ev.kind == Kind.REACT:
        return f"  * {tag}{ev.author} reacted {ev.text} to {target}"
    if ev.kind == Kind.EDIT:
        return f"  * {tag}{ev.author} edited {target}: {ev.text}"
    if ev.kind == Kind.DELETE:
        return f"  * {tag}{ev.author} deleted {target}"
    if ev.kind == Kind.JOIN:
        return f"  * {ev.author} joined #{ev.channel}"
    if ev.kind == Kind.LEAVE:
        return f"  * {ev.author} left #{ev.channel}"
    if ev.kind == Kind.ONLINE:
        return f"  * {ev.author} is online"
    if ev.kind == Kind.OFFLINE:
        return f"  * {ev.author} went offline"
    return None
