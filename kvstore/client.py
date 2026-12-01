"""Client library. R and W are arguments of every call, so quorum sizes change per request
without touching the cluster.

The library owns version creation. A put creates a version whose dot is
(actor, n): this client session and its n-th write to the key. The version's ``seen`` set
is the context from an earlier get: exactly the writes the client had read. A version
supersedes exactly the writes in its ``seen`` set, so two writes made without reading each
other are always concurrent, even when the same client makes both (for example once on each
side of a partition).

The actor is the given client id plus a random per-session suffix, so a restarted client
never reuses a dot from an earlier session.
"""

from __future__ import annotations

import random
import threading
import time
import uuid
from collections import defaultdict
from dataclasses import dataclass, field

import grpc

from . import policy
from .convert import dots_from_pb, version_to_pb, versions_from_pb
from .gen import kv_pb2, kv_pb2_grpc
from .vclock import DotSet, Version


@dataclass
class GetResult:
    ok: bool
    versions: list[Version] = field(default_factory=list)
    context: DotSet = field(default_factory=DotSet)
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
    version: Version | None = None
    acks: int = 0
    latency_ms: float = 0.0
    node: str = ""
    error: str = ""

    @property
    def history(self) -> DotSet:
        """Context to use for a write that follows this one."""
        return self.version.history if self.version else DotSet()


class KVClient:
    def __init__(self, nodes: dict[str, str], client_id: str | None = None,
                 rpc_timeout_s: float = 5.0, seed: int | None = None):
        """``nodes``: node id -> address of the coordinators this client may contact."""
        self.nodes = dict(nodes)
        self.client_id = client_id or "c"
        self.actor = f"{self.client_id}.{uuid.uuid4().hex[:6]}"
        self.rpc_timeout_s = rpc_timeout_s
        self._rng = random.Random(seed)
        self._counters: dict[str, int] = defaultdict(int)
        self._lock = threading.Lock()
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
            resp = self._stubs[nid].Get(kv_pb2.GetRequest(key=key, r=r, client_id=self.actor),
                                        timeout=self.rpc_timeout_s)
        except grpc.RpcError as e:
            return GetResult(ok=False, latency_ms=(time.perf_counter() - t0) * 1000, node=nid,
                             error=f"rpc: {e.code().name}")
        lat = (time.perf_counter() - t0) * 1000
        return GetResult(ok=resp.ok, versions=versions_from_pb(resp.versions),
                         context=dots_from_pb(resp.context), replies=resp.replies,
                         latency_ms=lat, node=nid, error=resp.error)

    def new_version(self, key: str, value: str, context: DotSet | None) -> Version:
        context = context or DotSet()
        with self._lock:
            n = max(self._counters[key], context.max_counter(self.actor)) + 1
            self._counters[key] = n
            return Version(value, self.actor, n, context)

    def put(self, key: str, value: str, context: DotSet | None = None, w: int = 2,
            node: str | None = None) -> PutResult:
        """Write ``value`` as a successor of exactly the writes in ``context``."""
        nid = self._pick(node)
        v = self.new_version(key, value, context)
        req = kv_pb2.PutRequest(key=key, version=version_to_pb(v), w=w, client_id=self.actor)
        t0 = time.perf_counter()
        try:
            resp = self._stubs[nid].Put(req, timeout=self.rpc_timeout_s)
        except grpc.RpcError as e:
            return PutResult(ok=False, version=v, latency_ms=(time.perf_counter() - t0) * 1000,
                             node=nid, error=f"rpc: {e.code().name}")
        lat = (time.perf_counter() - t0) * 1000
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
        p = self.put(key, value, context=ctx.union(g.context), w=w, node=node)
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
