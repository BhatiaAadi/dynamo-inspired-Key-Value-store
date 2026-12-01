"""E1: concurrent updates.

For each (R, W): K clients read the same key, then all write it at the same instant, each
through a random coordinator. A reader then reads with R. We compare the versions the read
returns with the true number of concurrent versions (computed from the clocks of the writes
that reached a replica). A second sweep varies K at R = W = 2.
"""

from __future__ import annotations

import argparse
import threading
import time

from common import BASE_MS, JITTER_MS, QUORUMS, RESULTS, TIMEOUT_MS, write_csv

from kvstore.client import KVClient
from kvstore.cluster import LocalCluster
from kvstore.vclock import reconcile


def trial(cluster, key, r, w, k, seed):
    setup = KVClient(cluster.addrs, client_id=f"setup-{seed}", seed=seed)
    base = setup.put(key, "v0", w=3)
    assert base.ok
    writers = [KVClient(cluster.addrs, client_id=f"w{i}-{seed}", seed=seed * 100 + i) for i in range(k)]
    barrier = threading.Barrier(k)
    out = [None] * k

    def run(i):
        g = writers[i].get(key, r=r)
        barrier.wait()
        p = writers[i].put(key, f"v{i + 1}", context=g.context if g.ok else None, w=w)
        out[i] = (g, p)

    ts = [threading.Thread(target=run, args=(i,)) for i in range(k)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    # Every attempted put was stored at least at its coordinator (no rollback), so the
    # true sibling set is the maximal elements of all attempted versions.
    truth = reconcile([base.version] + [p.version for _, p in out if p.version is not None])
    reader = KVClient(cluster.addrs, client_id=f"reader-{seed}", seed=seed + 7)
    rg = reader.get(key, r=r)
    for cl in [setup, reader, *writers]:
        cl.close()
    rows = []
    for i, (g, p) in enumerate(out):
        rows.append(dict(R=r, W=w, K=k, trial=seed, op="get", ok=int(g.ok), latency_ms=round(g.latency_ms, 3), versions=len(g.versions)))
        rows.append(dict(R=r, W=w, K=k, trial=seed, op="put", ok=int(p.ok), latency_ms=round(p.latency_ms, 3), versions=""))
    rows.append(dict(R=r, W=w, K=k, trial=seed, op="read_after", ok=int(rg.ok), latency_ms=round(rg.latency_ms, 3),
                     versions=len(rg.versions)))
    rows.append(dict(R=r, W=w, K=k, trial=seed, op="truth", ok=1, latency_ms="", versions=len(truth)))
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=30)
    a = ap.parse_args()
    rows = []
    with LocalCluster(timeout_ms=TIMEOUT_MS, delay_ms=BASE_MS, jitter_ms=JITTER_MS, anti_entropy_s=1.0) as c:
        seed = 0
        for r, w in QUORUMS:
            for _ in range(a.trials):
                seed += 1
                rows += trial(c, f"e1-q-{seed}", r, w, 4, seed)
            print(f"E1 quorum R={r} W={w} done", flush=True)
        for k in (1, 2, 4, 8, 16):
            for _ in range(a.trials):
                seed += 1
                rows += [dict(row, sweep="K") for row in trial(c, f"e1-k-{seed}", 2, 2, k, seed)]
            print(f"E1 K={k} done", flush=True)
            time.sleep(0.2)
    for row in rows:
        row.setdefault("sweep", "RW")
    write_csv(RESULTS / "e1_concurrent.csv", rows)


if __name__ == "__main__":
    main()
