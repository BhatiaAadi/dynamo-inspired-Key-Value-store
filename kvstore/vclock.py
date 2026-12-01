"""Versions, causal history and sibling-set maintenance.

Every stored version is identified by a *dot* ``(actor, n)``: the client session that wrote
it and that session's n-th write to this key. Each version also records ``seen``: the exact
set of dots its writer had read (transitively) before writing.

    A supersedes B   iff   B.dot is in A.seen        ("A's writer had read B")

Anything else is concurrent and both are kept. Because ``seen`` is an exact set of dots and
not a per-actor maximum, reading dot (c, 4) does NOT imply having read (c, 2) or (c, 3):
those may have been written on the other side of a partition. See
docs/DESIGN_DECISIONS.md (D3) for the history of this design.

``DotSet`` stores the set compactly per actor as a contiguous prefix ``1..base`` plus a
small set of extra counters above it. In the common case (one session writing a key in
sequence) every set is a pure prefix, i.e. an ordinary vector-clock entry.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

Dot = tuple[str, int]


class DotSet:
    """Immutable set of dots: actor -> (base, extras) meaning {1..base} ∪ extras."""

    __slots__ = ("_e",)

    def __init__(self, entries: dict[str, tuple[int, frozenset[int]]] | None = None):
        self._e = {}
        for actor, (base, extras) in (entries or {}).items():
            base, extras = _normalize(base, extras)
            if base or extras:
                self._e[actor] = (base, extras)

    @classmethod
    def of(cls, *dots: Dot) -> "DotSet":
        out = cls()
        for d in dots:
            out = out.add(d)
        return out

    def contains(self, dot: Dot) -> bool:
        actor, n = dot
        base, extras = self._e.get(actor, (0, frozenset()))
        return n <= base or n in extras

    def add(self, dot: Dot) -> "DotSet":
        actor, n = dot
        base, extras = self._e.get(actor, (0, frozenset()))
        return DotSet({**self._e, actor: (base, extras | {n})})

    def union(self, *others: "DotSet") -> "DotSet":
        merged = dict(self._e)
        for o in others:
            for actor, (b, x) in o._e.items():
                b0, x0 = merged.get(actor, (0, frozenset()))
                merged[actor] = (max(b0, b), x0 | x)
        return DotSet(merged)

    def max_counter(self, actor: str) -> int:
        base, extras = self._e.get(actor, (0, frozenset()))
        return max([base, *extras])

    def items(self):
        return self._e.items()

    def __eq__(self, other):
        return isinstance(other, DotSet) and self._e == other._e

    def __hash__(self):
        return hash(tuple(sorted((a, b, tuple(sorted(x))) for a, (b, x) in self._e.items())))

    def __bool__(self):
        return bool(self._e)

    def __repr__(self):
        parts = []
        for a, (b, x) in sorted(self._e.items()):
            s = f"1..{b}" if b > 1 else ("1" if b == 1 else "")
            if x:
                s = ",".join(filter(None, [s, *map(str, sorted(x))]))
            parts.append(f"{a}:{{{s}}}")
        return "{" + ", ".join(parts) + "}"


def _normalize(base: int, extras) -> tuple[int, frozenset[int]]:
    extras = set(n for n in extras if n > base)
    while base + 1 in extras:
        base += 1
        extras.discard(base)
    return base, frozenset(extras)


class Order(Enum):
    EQUAL = "equal"
    BEFORE = "before"        # a happened-before b
    AFTER = "after"          # b happened-before a
    CONCURRENT = "concurrent"


@dataclass(frozen=True)
class Version:
    value: str
    actor: str
    counter: int
    seen: DotSet = field(default_factory=DotSet)

    @property
    def dot(self) -> Dot:
        return (self.actor, self.counter)

    @property
    def history(self) -> DotSet:
        """Every write this version reflects, itself included."""
        return self.seen.add(self.dot)


def supersedes(a: Version, b: Version) -> bool:
    return a.dot != b.dot and a.seen.contains(b.dot)


def relation(a: Version, b: Version) -> Order:
    if a.dot == b.dot:
        return Order.EQUAL
    if supersedes(a, b):
        return Order.AFTER
    if supersedes(b, a):
        return Order.BEFORE
    return Order.CONCURRENT


def context_of(versions) -> DotSet:
    """The context a client holds after reading ``versions``: all of their histories."""
    return DotSet().union(*(v.history for v in versions))


def reconcile(versions) -> list[Version]:
    """Reduce a collection of versions to its sibling set.

    A version is dropped only when another version's writer had read it (it is causally
    obsolete). Duplicates (same dot) collapse. Concurrent versions are all kept, so no
    write that has not been superseded is ever discarded.
    """
    unique: dict[Dot, Version] = {}
    for v in versions:
        unique.setdefault(v.dot, v)
    cands = list(unique.values())
    out = [v for v in cands if not any(supersedes(o, v) for o in cands)]
    out.sort(key=lambda v: v.dot)
    return out
