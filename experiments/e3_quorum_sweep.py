"""E3: quorum sweep for latency and stale reads (no partition).

For each (R, W): one writer updates a small set of keys in sequence (each write causally
follows the previous one), while reader threads read random keys through random
coordinators. A read is STALE if none of the versions it returns is, or has seen, the latest write that
had been acknowledged to the writer before the read started.
"""

from __future__ import annotations

import argparse
import random
import threading
import time

from common import BASE_MS, JITTER_MS, QUORUMS, RESULTS, TIMEOUT_MS, write_csv

from kvstore.client import KVClient
from kvstore.cluster import LocalCluster
from kvstore.vclock import covers

KEYS = [f"e3-{i}" for i in range(5)]


def run_setting(cluster, r, w, duration_s, readers):
    cluster.reset()
    acked: dict[str, dict] = {}
    lock = threading.Lock()
    stop = threading.Event()
    rows = []
    rows_lock = threading.Lock()

    def writer():
        c = KVClient(cluster.addrs, client_id=f"writer-{r}{w}", seed=r * 10 + w)
        rng = random.Random(1)
        seq = 0
        while not stop.is_set():
            key = rng.choice(KEYS)
            seq += 1
            with lock:
                last = acked.get(key)
            p = c.put(key, f"s{seq}", context=last.clock if last else None, w=w)
            if p.ok:
                with lock:
                    acked[key] = p.version
            with rows_lock:
                rows.append(dict(R=r, W=w, op="put", ok=int(p.ok), latency_ms=round(p.latency_ms, 3), stale=""))
            time.sleep(0.01)
        c.close()

    def reader(i):
        c = KVClient(cluster.addrs, client_id=f"reader{i}-{r}{w}", seed=1000 + i)
        rng = random.Random(i)
        while not stop.is_set():
            key = rng.choice(KEYS)
            with lock:
                expected = acked.get(key)
            g = c.get(key, r=r)
            stale = ""
            if g.ok and expected is not None:
                stale = int(not any(covers(v.clock, expected.dot) for v in g.versions))
            with rows_lock:
                rows.append(dict(R=r, W=w, op="get", ok=int(g.ok), latency_ms=round(g.latency_ms, 3), stale=stale))
            time.sleep(0.002)
        c.close()

    ts = [threading.Thread(target=writer)] + [threading.Thread(target=reader, args=(i,)) for i in range(readers)]
    [t.start() for t in ts]
    time.sleep(duration_s)
    stop.set()
    [t.join() for t in ts]
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--duration", type=float, default=8.0, help="seconds per (R, W) setting")
    ap.add_argument("--readers", type=int, default=4)
    a = ap.parse_args()
    rows = []
    with LocalCluster(timeout_ms=TIMEOUT_MS, delay_ms=BASE_MS, jitter_ms=JITTER_MS, anti_entropy_s=1.0) as c:
        for r, w in QUORUMS:
            got = run_setting(c, r, w, a.duration, a.readers)
            reads = [x for x in got if x["op"] == "get" and x["stale"] != ""]
            rate = sum(x["stale"] for x in reads) / max(1, len(reads))
            print(f"E3 R={r} W={w}: {len(got)} ops, stale-read rate {rate:.3f}", flush=True)
            rows += got
    write_csv(RESULTS / "e3_quorum_sweep.csv", rows)


if __name__ == "__main__":
    main()
