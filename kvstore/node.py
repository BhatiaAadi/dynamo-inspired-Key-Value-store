"""A replica node. Every node stores every key (N = 3 nodes = 3 replicas per key) and can
coordinate any client request.

Run:  python -m kvstore.node --id n1 --port 50051 --peers n2=localhost:50052,n3=localhost:50053
"""

from __future__ import annotations

import argparse
import logging
import random
import signal
import threading
import time
from concurrent import futures

import grpc

from .convert import clock_from_pb, clock_to_pb, versions_from_pb, versions_to_pb
from .gen import kv_pb2, kv_pb2_grpc
from .vclock import Version, context_of, merge, reconcile

log = logging.getLogger("kvstore.node")


class Store:
    """In-memory map key -> sibling set. Every write goes through vclock.reconcile, so a
    stored version is dropped only when another stored version causally supersedes it."""

    def __init__(self):
        self._data: dict[str, list[Version]] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> list[Version]:
        with self._lock:
            return list(self._data.get(key, []))

    def merge(self, key: str, incoming: list[Version]) -> list[Version]:
        with self._lock:
            merged = reconcile(self._data.get(key, []) + list(incoming))
            self._data[key] = merged
            return list(merged)

    def items(self) -> list[tuple[str, list[Version]]]:
        with self._lock:
            return [(k, list(v)) for k, v in self._data.items()]

    def clear(self):
        with self._lock:
            self._data.clear()


class Network:
    """Outgoing node-to-node messaging with injected delay and partitions.

    A partition is modelled as silent message loss: a message to a blocked peer is never
    delivered, so the sender learns nothing until its deadline passes. Nodes stay up and
    keep serving their own side.
    """

    def __init__(self, node_id: str, peers: dict[str, str]):
        self.node_id = node_id
        self.peers = dict(peers)
        self.blocked: set[str] = set()
        self.base_ms = 0.0
        self.jitter_ms = 0.0
        self._lock = threading.Lock()
        self._stubs = {
            pid: kv_pb2_grpc.ReplicaStub(grpc.insecure_channel(addr)) for pid, addr in peers.items()
        }
        self.pool = futures.ThreadPoolExecutor(max_workers=64, thread_name_prefix=f"{node_id}-net")

    def is_blocked(self, peer: str) -> bool:
        with self._lock:
            return peer in self.blocked

    def set_blocked(self, peers):
        with self._lock:
            self.blocked = set(peers)

    def set_delay(self, base_ms: float, jitter_ms: float):
        with self._lock:
            self.base_ms, self.jitter_ms = base_ms, jitter_ms

    def _sample_delay_s(self) -> float:
        with self._lock:
            return (self.base_ms + random.uniform(0, self.jitter_ms)) / 1000.0

    def call(self, peer: str, method: str, request, deadline: float):
        """Blocking call; returns the response, or None if lost, failed or late."""
        if self.is_blocked(peer):
            time.sleep(max(0.0, deadline - time.monotonic()))
            return None
        time.sleep(self._sample_delay_s())
        if self.is_blocked(peer):  # partition began while the message was in flight
            time.sleep(max(0.0, deadline - time.monotonic()))
            return None
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        try:
            return getattr(self._stubs[peer], method)(request, timeout=remaining)
        except grpc.RpcError as e:
            log.debug("%s -> %s %s failed: %s", self.node_id, peer, method, e.code())
            return None

    def submit(self, peer: str, method: str, request, deadline: float) -> futures.Future:
        return self.pool.submit(self.call, peer, method, request, deadline)


class Node(kv_pb2_grpc.KVServicer, kv_pb2_grpc.ReplicaServicer, kv_pb2_grpc.AdminServicer):
    def __init__(self, node_id: str, peers: dict[str, str], timeout_s: float = 0.5,
                 ae_enabled: bool = True, ae_interval_s: float = 1.0):
        self.node_id = node_id
        self.store = Store()
        self.net = Network(node_id, peers)
        self.n = 1 + len(peers)
        self.timeout_s = timeout_s
        self.ae_enabled = ae_enabled
        self.ae_interval_s = ae_interval_s
        # This node's vector clock: its local view of global logical time, one entry per node.
        self.vc: dict[str, int] = {}
        self._vc_lock = threading.Lock()
        self._stop = threading.Event()
        # Separate pool so read-repair tasks never wait on fetches queued behind them.
        self._bg = futures.ThreadPoolExecutor(max_workers=16, thread_name_prefix=f"{node_id}-bg")
        self._ae_thread = threading.Thread(target=self._anti_entropy_loop, daemon=True)
        self._ae_thread.start()

    # ------------------------------------------------------------------ client API

    # ------------------------------------------------------------------ vector clock

    def _observe(self, versions):
        """Merge the clocks of versions received from elsewhere into this node's clock."""
        if versions:
            with self._vc_lock:
                self.vc = merge(self.vc, *(v.clock for v in versions))

    def _create_version(self, key: str, value: str, context: dict[str, int]):
        """Tick this node's clock and store a new version stamped with that event.

        Ticking and storing happen under one lock, so the sibling set stored right after
        event n contains every earlier still-live version this node created. Replicating
        that whole set (not just the new version) guarantees that any replica holding
        version (n, k) also holds this node's concurrent versions with smaller counters,
        so a client's context {node: k} never claims an event it did not actually see.
        """
        with self._vc_lock:
            self.vc = merge(self.vc, context)
            self.vc[self.node_id] = self.vc.get(self.node_id, 0) + 1
            version = Version(value, self.node_id, self.vc[self.node_id], dict(context))
            siblings = self.store.merge(key, [version])
        return version, siblings

    # ------------------------------------------------------------------ client API

    def Put(self, req, ctx):
        if not 1 <= req.w <= self.n:
            return kv_pb2.PutResponse(ok=False, error=f"W must be in 1..{self.n}")
        deadline = time.monotonic() + self.timeout_s
        # The coordinator is itself a replica: its local write is the first ack. As in
        # Dynamo, this write is not rolled back if the quorum is later missed.
        version, siblings = self._create_version(req.key, req.value, clock_from_pb(req.context))
        acks = 1
        msg = kv_pb2.ReplicateRequest(from_node=self.node_id, key=req.key,
                                      versions=versions_to_pb(siblings))
        pending = [self.net.submit(p, "Replicate", msg, deadline) for p in self.net.peers]
        if acks < req.w:
            try:
                for f in futures.as_completed(pending, timeout=max(0.0, deadline - time.monotonic())):
                    resp = f.result()
                    if resp is not None and resp.ok:
                        acks += 1
                        if acks >= req.w:
                            break
            except futures.TimeoutError:
                pass
        # Replication to the remaining replicas continues in the background.
        made = versions_to_pb([version])[0]
        if acks >= req.w:
            return kv_pb2.PutResponse(ok=True, acks=acks, version=made)
        return kv_pb2.PutResponse(ok=False, acks=acks, version=made,
                                  error=f"write quorum not met: {acks}/{req.w} acks")

    def Get(self, req, ctx):
        if not 1 <= req.r <= self.n:
            return kv_pb2.GetResponse(ok=False, error=f"R must be in 1..{self.n}")
        deadline = time.monotonic() + self.timeout_s
        replies: dict[str, list[Version]] = {self.node_id: self.store.get(req.key)}
        msg = kv_pb2.FetchRequest(from_node=self.node_id, key=req.key)
        pending = {self.net.submit(p, "Fetch", msg, deadline): p for p in self.net.peers}
        if len(replies) < req.r:
            try:
                for f in futures.as_completed(pending, timeout=max(0.0, deadline - time.monotonic())):
                    resp = f.result()
                    if resp is not None and resp.ok:
                        replies[pending[f]] = versions_from_pb(resp.versions)
                        self._observe(replies[pending[f]])
                        if len(replies) >= req.r:
                            break
            except futures.TimeoutError:
                pass
        self._bg.submit(self._read_repair, req.key, dict(replies), pending)
        if len(replies) < req.r:
            return kv_pb2.GetResponse(ok=False, replies=len(replies),
                                      error=f"read quorum not met: {len(replies)}/{req.r} replies")
        merged = reconcile([v for vs in replies.values() for v in vs])
        return kv_pb2.GetResponse(ok=True, versions=versions_to_pb(merged),
                                  context=clock_to_pb(context_of(merged)),
                                  replies=len(replies))

    def _read_repair(self, key, replies, pending):
        """After a read, wait for the late replies and push the merged sibling set to any
        replica that is missing part of it."""
        for f, peer in pending.items():
            if peer in replies:
                continue
            resp = f.result()
            if resp is not None and resp.ok:
                replies[peer] = versions_from_pb(resp.versions)
        merged = reconcile([v for vs in replies.values() for v in vs])
        if not merged:
            return
        want = {v.dot for v in merged}
        deadline = time.monotonic() + self.timeout_s
        for node, vs in replies.items():
            if {v.dot for v in vs} == want:
                continue
            if node == self.node_id:
                self.store.merge(key, merged)
            else:
                self.net.submit(node, "Replicate", kv_pb2.ReplicateRequest(
                    from_node=self.node_id, key=key, versions=versions_to_pb(merged)), deadline)

    # ------------------------------------------------------------------ replica API

    def _reject_if_partitioned(self, from_node, ctx):
        if self.net.is_blocked(from_node):
            ctx.abort(grpc.StatusCode.UNAVAILABLE, "partitioned")

    def Replicate(self, req, ctx):
        self._reject_if_partitioned(req.from_node, ctx)
        incoming = versions_from_pb(req.versions)
        self._observe(incoming)
        self.store.merge(req.key, incoming)
        return kv_pb2.ReplicateResponse(ok=True)

    def Fetch(self, req, ctx):
        self._reject_if_partitioned(req.from_node, ctx)
        return kv_pb2.FetchResponse(ok=True, versions=versions_to_pb(self.store.get(req.key)))

    def FetchAll(self, req, ctx):
        self._reject_if_partitioned(req.from_node, ctx)
        items = [kv_pb2.KeyVersions(key=k, versions=versions_to_pb(vs)) for k, vs in self.store.items()]
        return kv_pb2.FetchAllResponse(ok=True, items=items)

    # ------------------------------------------------------------------ anti-entropy

    def _anti_entropy_loop(self):
        """Every interval, pull all data from each reachable peer and merge it. Because
        every node pulls from every other, divergent sides converge once a partition heals,
        even for keys no client reads again."""
        while not self._stop.is_set():
            self._stop.wait(self.ae_interval_s)
            if not self.ae_enabled:
                continue
            for peer in self.net.peers:
                if self.net.is_blocked(peer):
                    continue
                resp = self.net.call(peer, "FetchAll", kv_pb2.FetchAllRequest(from_node=self.node_id),
                                     time.monotonic() + max(self.timeout_s, 1.0))
                if resp is None:
                    continue
                for item in resp.items:
                    incoming = versions_from_pb(item.versions)
                    self._observe(incoming)
                    self.store.merge(item.key, incoming)

    # ------------------------------------------------------------------ admin API

    def SetPartition(self, req, ctx):
        self.net.set_blocked(req.blocked_peers)
        log.info("%s blocked peers: %s", self.node_id, sorted(req.blocked_peers))
        return kv_pb2.AdminResponse(ok=True, node_id=self.node_id)

    def SetDelay(self, req, ctx):
        self.net.set_delay(req.base_ms, req.jitter_ms)
        return kv_pb2.AdminResponse(ok=True, node_id=self.node_id)

    def SetAntiEntropy(self, req, ctx):
        self.ae_enabled = req.enabled
        if req.interval_s > 0:
            self.ae_interval_s = req.interval_s
        return kv_pb2.AdminResponse(ok=True, node_id=self.node_id)

    def Inspect(self, req, ctx):
        with self._vc_lock:
            vc = dict(self.vc)
        return kv_pb2.InspectResponse(node_id=self.node_id, versions=versions_to_pb(self.store.get(req.key)),
                                      node_clock=clock_to_pb(vc))

    def Reset(self, req, ctx):
        # The clock is kept: logical time never goes backwards, so a dot is never reused.
        self.store.clear()
        return kv_pb2.AdminResponse(ok=True, node_id=self.node_id)

    def stop(self):
        self._stop.set()


def parse_peers(s: str) -> dict[str, str]:
    out = {}
    for part in filter(None, s.split(",")):
        pid, addr = part.split("=", 1)
        out[pid] = addr
    return out


def serve(node_id, port, peers, timeout_s, delay_ms, jitter_ms, ae_enabled, ae_interval_s):
    node = Node(node_id, peers, timeout_s=timeout_s, ae_enabled=ae_enabled, ae_interval_s=ae_interval_s)
    node.net.set_delay(delay_ms, jitter_ms)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=64))
    kv_pb2_grpc.add_KVServicer_to_server(node, server)
    kv_pb2_grpc.add_ReplicaServicer_to_server(node, server)
    kv_pb2_grpc.add_AdminServicer_to_server(node, server)
    server.add_insecure_port(f"127.0.0.1:{port}")
    server.start()
    log.info("node %s listening on %d, peers=%s", node_id, port, peers)
    done = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: done.set())
    signal.signal(signal.SIGINT, lambda *_: done.set())
    done.wait()
    node.stop()
    server.stop(grace=0.5).wait()


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--id", required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", required=True, help="id=host:port,id=host:port")
    ap.add_argument("--timeout-ms", type=float, default=500)
    ap.add_argument("--delay-ms", type=float, default=0)
    ap.add_argument("--jitter-ms", type=float, default=0)
    ap.add_argument("--no-anti-entropy", action="store_true")
    ap.add_argument("--anti-entropy-s", type=float, default=1.0)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    serve(a.id, a.port, parse_peers(a.peers), a.timeout_ms / 1000, a.delay_ms, a.jitter_ms,
          not a.no_anti_entropy, a.anti_entropy_s)


if __name__ == "__main__":
    main()
