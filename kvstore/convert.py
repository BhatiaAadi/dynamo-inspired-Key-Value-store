"""Conversions between protobuf messages and kvstore.vclock types."""

from __future__ import annotations

from .gen import kv_pb2
from .vclock import DotSet, Version


def dots_to_pb(ds: DotSet) -> kv_pb2.DotSet:
    return kv_pb2.DotSet(actors={a: kv_pb2.ActorDots(base=b, extras=sorted(x)) for a, (b, x) in ds.items()})


def dots_from_pb(msg: kv_pb2.DotSet) -> DotSet:
    return DotSet({a: (d.base, frozenset(d.extras)) for a, d in msg.actors.items()})


def version_to_pb(v: Version) -> kv_pb2.Version:
    return kv_pb2.Version(value=v.value, seen=dots_to_pb(v.seen), actor=v.actor, counter=v.counter)


def version_from_pb(msg: kv_pb2.Version) -> Version:
    return Version(msg.value, msg.actor, msg.counter, dots_from_pb(msg.seen))


def versions_to_pb(vs) -> list[kv_pb2.Version]:
    return [version_to_pb(v) for v in vs]


def versions_from_pb(msgs) -> list[Version]:
    return [version_from_pb(m) for m in msgs]
