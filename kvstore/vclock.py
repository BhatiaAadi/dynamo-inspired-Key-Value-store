"""Vector clocks of size N (one entry per node) and sibling-set maintenance.

Each node n_i keeps a vector clock V_i with one entry per node: its local view of global
logical time. When n_i coordinates a write it ticks its own entry, V_i[n_i] += 1. Whenever
it receives versions from another node it merges their clocks into V_i.

Every stored version carries:
  * ``context``: the vector clock the client had read before writing, i.e. which writes
    the new value is based on;
  * a *dot* ``(node, counter)``: the event that created the version, i.e. node n_i at
    logical time V_i[n_i].

Its full vector clock is ``context`` with the dot applied, a vector of size <= N.

Version A supersedes version B iff  A.context[B.node] >= B.counter,  meaning B's creating
event is in A's causal past. Otherwise the two are concurrent and both are kept.

Why the dot: comparing only full clocks would treat two writes coordinated by the same node
from the same read, ({n2:2} and {n2:3}), as ordered, and silently drop the first. Comparing
one version's *context* against the other's *dot* tells them apart. This is the "dotted
version vector" refinement of Dynamo's vector clocks (Preguica et al., 2010; used by Riak).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

Clock = dict[str, int]
Dot = tuple[str, int]


class Order(Enum):
    EQUAL = "equal"
    BEFORE = "before"        # a happened-before b
    AFTER = "after"          # b happened-before a
    CONCURRENT = "concurrent"


def compare(a: Clock, b: Clock) -> Order:
    """Classic vector-clock comparison."""
    a_le_b = all(v <= b.get(k, 0) for k, v in a.items())
    b_le_a = all(v <= a.get(k, 0) for k, v in b.items())
    if a_le_b and b_le_a:
        return Order.EQUAL
    if a_le_b:
        return Order.BEFORE
    if b_le_a:
        return Order.AFTER
    return Order.CONCURRENT


def merge(*clocks: Clock) -> Clock:
    """Pointwise maximum."""
    out: Clock = {}
    for c in clocks:
        for k, v in c.items():
            if v > out.get(k, 0):
                out[k] = v
    return out


@dataclass(frozen=True, eq=False)
class Version:
    value: str
    node: str           # dot: node whose event created this version ...
    counter: int        # ... and that node's logical time at the event
    context: Clock = field(default_factory=dict)

    @property
    def dot(self) -> Dot:
        return (self.node, self.counter)

    @property
    def clock(self) -> Clock:
        """Full vector clock: the context plus this version's own event."""
        return merge(self.context, {self.node: self.counter})

    def __eq__(self, other):
        return isinstance(other, Version) and self.dot == other.dot and self.value == other.value

    def __hash__(self):
        return hash(self.dot)


def covers(clock: Clock, dot: Dot) -> bool:
    """True if the event ``dot`` is in the causal past described by ``clock``."""
    node, n = dot
    return clock.get(node, 0) >= n


def supersedes(a: Version, b: Version) -> bool:
    return a.dot != b.dot and covers(a.context, b.dot)


def relation(a: Version, b: Version) -> Order:
    if a.dot == b.dot:
        return Order.EQUAL
    if supersedes(a, b):
        return Order.AFTER
    if supersedes(b, a):
        return Order.BEFORE
    return Order.CONCURRENT


def context_of(versions) -> Clock:
    """The context a client holds after reading ``versions``: the merge of their clocks."""
    return merge(*(v.clock for v in versions))


def reconcile(versions) -> list[Version]:
    """Reduce a collection of versions to its sibling set.

    A version is dropped only when another version's context contains its creating event
    (it is causally obsolete). Duplicates (same dot) collapse. Concurrent versions are all
    kept, so no write that has not been superseded is ever discarded.
    """
    unique: dict[Dot, Version] = {}
    for v in versions:
        unique.setdefault(v.dot, v)
    cands = list(unique.values())
    out = [v for v in cands if not any(supersedes(o, v) for o in cands)]
    out.sort(key=lambda v: v.dot)
    return out
