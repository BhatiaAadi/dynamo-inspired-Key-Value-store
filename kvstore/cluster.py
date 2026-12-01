"""Start a local cluster of node processes and control it (partitions, delay, inspection).

    python -m kvstore.cluster            # start 3 nodes and wait for Ctrl-C
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import grpc

from .convert import versions_from_pb
from .gen import kv_pb2, kv_pb2_grpc

ROOT = Path(__file__).resolve().parent.parent
CLUSTER_FILE = ROOT / "cluster.json"


class LocalCluster:
    def __init__(self, n: int = 3, base_port: int = 50051, timeout_ms: float = 500,
                 delay_ms: float = 0, jitter_ms: float = 0, anti_entropy: bool = True,
                 anti_entropy_s: float = 1.0, log_dir: Path | None = None):
        self.ids = [f"n{i + 1}" for i in range(n)]
        self.addrs = {nid: f"127.0.0.1:{base_port + i}" for i, nid in enumerate(self.ids)}
        self.timeout_ms = timeout_ms
        self.delay_ms, self.jitter_ms = delay_ms, jitter_ms
        self.anti_entropy, self.anti_entropy_s = anti_entropy, anti_entropy_s
        self.log_dir = Path(log_dir or ROOT / "logs")
        self.procs: dict[str, subprocess.Popen] = {}
        self._logs = []
        self._admin = {nid: _admin_stub(a) for nid, a in self.addrs.items()}

    # ---------------------------------------------------------------- lifecycle

    def start(self):
        self.log_dir.mkdir(parents=True, exist_ok=True)
        for nid in self.ids:
            peers = ",".join(f"{p}={a}" for p, a in self.addrs.items() if p != nid)
            cmd = [sys.executable, "-m", "kvstore.node", "--id", nid,
                   "--port", self.addrs[nid].rsplit(":", 1)[1], "--peers", peers,
                   "--timeout-ms", str(self.timeout_ms), "--delay-ms", str(self.delay_ms),
                   "--jitter-ms", str(self.jitter_ms), "--anti-entropy-s", str(self.anti_entropy_s)]
            if not self.anti_entropy:
                cmd.append("--no-anti-entropy")
            log = open(self.log_dir / f"{nid}.log", "w")
            self._logs.append(log)
            self.procs[nid] = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT,
                                               env={**os.environ, "PYTHONUNBUFFERED": "1"})
        try:
            for nid, addr in self.addrs.items():
                grpc.channel_ready_future(_channel(addr)).result(timeout=15)
                if self.procs[nid].poll() is not None:
                    raise RuntimeError(f"node {nid} exited during startup; see {self.log_dir / (nid + '.log')}")
        except BaseException:
            self.stop()  # never leave half a cluster holding ports
            raise
        return self

    def stop(self):
        for p in self.procs.values():
            p.terminate()
        for p in self.procs.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        self.procs.clear()
        for f in self._logs:
            f.close()
        self._logs.clear()

    def __enter__(self):
        return self.start()

    def __exit__(self, *exc):
        self.stop()

    # ---------------------------------------------------------------- control

    def partition(self, *groups):
        """partition(["n1"], ["n2", "n3"]): nodes talk only within their own group."""
        cluster_admin_partition(self.addrs, groups)

    def heal(self):
        cluster_admin_partition(self.addrs, [self.ids])

    def set_delay(self, base_ms: float, jitter_ms: float = 0):
        self.delay_ms, self.jitter_ms = base_ms, jitter_ms
        cluster_admin_delay(self.addrs, base_ms, jitter_ms)

    def set_anti_entropy(self, enabled: bool, interval_s: float = 0):
        for s in self._admin.values():
            s.SetAntiEntropy(kv_pb2.SetAntiEntropyRequest(enabled=enabled, interval_s=interval_s))

    def inspect(self, key: str):
        return cluster_admin_inspect(self.addrs, key)

    def reset(self):
        """Empty every replica. Anti-entropy is paused and in-flight replication / read repair
        (bounded by the coordinator deadline plus the injected delay) is allowed to drain
        first, so no old version can be copied back onto an already-cleared node."""
        self.set_anti_entropy(False)
        time.sleep((self.timeout_ms + self.delay_ms + self.jitter_ms) / 1000 + 0.1)
        for s in self._admin.values():
            s.Reset(kv_pb2.ResetRequest())
        if self.anti_entropy:
            self.set_anti_entropy(True)


_CHANNELS: dict[str, grpc.Channel] = {}


def _channel(addr: str) -> grpc.Channel:
    """One shared channel per address, so repeated admin calls don't leak sockets."""
    if addr not in _CHANNELS:
        _CHANNELS[addr] = grpc.insecure_channel(addr)
    return _CHANNELS[addr]


def _admin_stub(addr):
    return kv_pb2_grpc.AdminStub(_channel(addr))


def cluster_admin_delay(addrs: dict[str, str], base_ms: float, jitter_ms: float):
    for addr in addrs.values():
        _admin_stub(addr).SetDelay(kv_pb2.SetDelayRequest(base_ms=base_ms, jitter_ms=jitter_ms))


def cluster_admin_partition(addrs: dict[str, str], groups):
    group_of = {nid: i for i, g in enumerate(groups) for nid in g}
    for nid, addr in addrs.items():
        blocked = [p for p in addrs if p != nid and group_of.get(p) != group_of.get(nid)]
        _admin_stub(addr).SetPartition(kv_pb2.SetPartitionRequest(blocked_peers=blocked))


def cluster_admin_inspect(addrs: dict[str, str], key: str, with_clocks: bool = False):
    """Each replica's local versions of ``key`` (and, optionally, each node's own vector clock)."""
    out, clocks = {}, {}
    for nid, addr in addrs.items():
        resp = _admin_stub(addr).Inspect(kv_pb2.InspectRequest(key=key))
        out[nid] = versions_from_pb(resp.versions)
        clocks[nid] = dict(resp.node_clock.entries)
    return (out, clocks) if with_clocks else out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--nodes", type=int, default=3)
    ap.add_argument("--base-port", type=int, default=50051)
    ap.add_argument("--timeout-ms", type=float, default=500)
    ap.add_argument("--delay-ms", type=float, default=0)
    ap.add_argument("--jitter-ms", type=float, default=0)
    a = ap.parse_args()
    # Treat SIGTERM like Ctrl-C so the node processes and cluster.json are always cleaned up.
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    c = LocalCluster(a.nodes, a.base_port, a.timeout_ms, a.delay_ms, a.jitter_ms).start()
    # Only the interactive cluster publishes its addresses for kvstore.cli; tests and
    # experiments start their own clusters and must not overwrite this file.
    CLUSTER_FILE.write_text(json.dumps({"nodes": c.addrs}, indent=2))
    print(f"cluster up: {c.addrs}  (written to {CLUSTER_FILE}); Ctrl-C to stop")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        pass
    finally:
        c.stop()
        CLUSTER_FILE.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
