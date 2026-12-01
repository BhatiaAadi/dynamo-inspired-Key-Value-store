"""Declared conflict-resolution policy: set union.

Every value is read as a set of items:
  * a JSON array of strings is that set;
  * anything else is the one-item set {value}.

Resolving concurrent versions yields the sorted union of their sets, encoded as a JSON
array. The policy is commutative, associative and idempotent, so every replica and every
client that resolves the same siblings gets the same answer, in any order, any number of
times. See docs/DESIGN_DECISIONS.md (D1).
"""

from __future__ import annotations

import json

from .vclock import DotSet, Version, context_of

POLICY_NAME = "set-union"


def as_set(value: str) -> set[str]:
    try:
        parsed = json.loads(value)
    except (ValueError, TypeError):
        return {value}
    if isinstance(parsed, list) and all(isinstance(x, str) for x in parsed):
        return set(parsed)
    return {value}


def encode(items: set[str] | list[str]) -> str:
    return json.dumps(sorted(set(items)))


def resolve(versions: list[Version]) -> tuple[str, DotSet]:
    """Return (resolved value, context covering every input version)."""
    if not versions:
        return encode(set()), DotSet()
    items: set[str] = set()
    for v in versions:
        items |= as_set(v.value)
    return encode(items), context_of(versions)
