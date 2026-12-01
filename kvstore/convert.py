"""Conversions between protobuf messages and kvstore.vclock types."""

from __future__ import annotations

from .gen import kv_pb2
from .vclock import Version


def clock_to_pb(clock: dict[str, int]) -> kv_pb2.VectorClock:
    return kv_pb2.VectorClock(entries=clock)


def clock_from_pb(msg: kv_pb2.VectorClock) -> dict[str, int]:
    return dict(msg.entries)


def version_to_pb(v: Version) -> kv_pb2.Version:
    return kv_pb2.Version(value=v.value, context=clock_to_pb(v.context), node=v.node, counter=v.counter)


def version_from_pb(msg: kv_pb2.Version) -> Version:
    return Version(msg.value, msg.node, msg.counter, clock_from_pb(msg.context))


def versions_to_pb(vs) -> list[kv_pb2.Version]:
    return [version_to_pb(v) for v in vs]


def versions_from_pb(msgs) -> list[Version]:
    return [version_from_pb(m) for m in msgs]
