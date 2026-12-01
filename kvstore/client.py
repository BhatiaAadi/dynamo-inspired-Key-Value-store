"""Client library. R and W are arguments of every call, so quorum sizes change per request
without touching the cluster.

A get returns every concurrent version plus a *context*: the merge of their vector clocks.
A put sends that context with the new value; the coordinating node stamps the new version
with an event from its own vector clock (see kvstore/vclock.py). The new version
supersedes exactly the versions covered by the context, so two writes made without seeing
each other are always concurrent, even when they go through the same node.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field

import grpc

from . import policy
from .convert import clock_from_pb, clock_to_pb, version_from_pb, versions_from_pb
from .gen import kv_pb2, kv_pb2_grpc
from .vclock import Clock, Version, merge


@dataclass
class GetResult:
    ok: bool
    versions: list[Version] = field(default_factory=list)
    context: Clock = field(default_factory=dict)
    replies: int = 0
    latency_ms: float = 0.0
    node: str = ""
    error: str = ""

    @property
    def conflict(self) -> bool:
        return len(self.versions) > 1


@dataclass
class PutResult:
    ok: bool
    version: Version | None = None   # the version the coordinator created (None if unreachable)
    acks: int = 0
    latency_ms: float = 0.0
    node: str = ""
    error: str = ""

    @property
    def clock(self) -> Clock:
        """Context to use for a write that follows this one."""
        return self.version.clock if self.version else {}


class KVClient:
    def __init__(self, nodes: dict[str, str], client_id: str | None = None,
                 rpc_timeout_s: float = 5.0, seed: int | None = None):
        """``nodes``: node id -> address of the coordinators this client may contact."""
        self.nodes = dict(nodes)
        self.client_id = client_id or "client"
        self.rpc_timeout_s = rpc_timeout_s
        self._rng = random.Random(seed)
        self._channels = {nid: grpc.insecure_channel(addr) for nid, addr in nodes.items()}
        self._stubs = {nid: kv_pb2_grpc.KVStub(ch) for nid, ch in self._channels.items()}

    def close(self):
        for ch in self._channels.values():
            ch.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _pick(self, node: str | None) -> str:
        return node if node is not None else self._rng.choice(sorted(self.nodes))

    def get(self, key: str, r: int = 2, node: str | None = None) -> GetResult:
        nid = self._pick(node)
        t0 = time.perf_counter()
        try:
            resp = self._stubs[nid].Get(kv_pb2.GetRequest(key=key, r=r, client_id=self.client_id),
                                        timeout=self.rpc_timeout_s)
        except grpc.RpcError as e:
            return GetResult(ok=False, latency_ms=(time.perf_counter() - t0) * 1000, node=nid,
                             error=f"rpc: {e.code().name}")
        lat = (time.perf_counter() - t0) * 1000
        return GetResult(ok=resp.ok, versions=versions_from_pb(resp.versions),
                         context=clock_from_pb(resp.context), replies=resp.replies,
                         latency_ms=lat, node=nid, error=resp.error)

    def put(self, key: str, value: str, context: Clock | None = None, w: int = 2,
            node: str | None = None) -> PutResult:
        """Write ``value`` as a successor of exactly the versions covered by ``context``."""
        nid = self._pick(node)
        req = kv_pb2.PutRequest(key=key, value=value, context=clock_to_pb(context or {}), w=w,
                                client_id=self.client_id)
        t0 = time.perf_counter()
        try:
            resp = self._stubs[nid].Put(req, timeout=self.rpc_timeout_s)
        except grpc.RpcError as e:
            return PutResult(ok=False, latency_ms=(time.perf_counter() - t0) * 1000, node=nid,
                             error=f"rpc: {e.code().name}")
        lat = (time.perf_counter() - t0) * 1000
        v = version_from_pb(resp.version) if resp.HasField("version") else None
        return PutResult(ok=resp.ok, version=v, acks=resp.acks, latency_ms=lat, node=nid,
                         error=resp.error)

    # ------------------------------------------------------------ reconciliation path

    def reconcile(self, key: str, r: int = 2, w: int = 2, node: str | None = None):
        """Read ``key``; if it has concurrent versions, resolve them with the declared policy
        and write the result back as a version that supersedes all of them.

        Returns (GetResult, PutResult | None, resolved_value | None).
        """
        g = self.get(key, r=r, node=node)
        if not g.ok or len(g.versions) <= 1:
            return g, None, (g.versions[0].value if g.ok and g.versions else None)
        value, ctx = policy.resolve(g.versions)
        p = self.put(key, value, context=merge(ctx, g.context), w=w, node=node)
        return g, p, value

    def add(self, key: str, item: str, r: int = 2, w: int = 2, node: str | None = None):
        """Read-modify-write: add ``item`` to the set stored at ``key``. Concurrent siblings
        seen by the read are resolved first, so the write also reconciles them."""
        g = self.get(key, r=r, node=node)
        if not g.ok:
            return g, None
        current, _ = policy.resolve(g.versions)
        items = policy.as_set(current) if g.versions else set()
        items.add(item)
        return g, self.put(key, policy.encode(items), context=g.context, w=w, node=node)
