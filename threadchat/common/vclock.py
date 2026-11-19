"""Vector clock helpers. A vector clock is a dict {server uuid: count}; missing entries are 0."""

from __future__ import annotations

VectorClock = dict[str, int]


def merge(a: VectorClock, b: VectorClock) -> VectorClock:
    """Element-wise maximum."""
    out = dict(a)
    for key, value in b.items():
        if value > out.get(key, 0):
            out[key] = value
    return out


def leq(a: VectorClock, b: VectorClock) -> bool:
    """True if every entry of a is <= the entry in b (b has seen everything a has)."""
    return all(value <= b.get(key, 0) for key, value in a.items())
