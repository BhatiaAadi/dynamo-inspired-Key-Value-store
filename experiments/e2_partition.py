"""E2: partition, divergent writes on both sides, reconnect, verify the declared rule.

For each (R, W) and trial:
  1. Write a base set {"base"} with W = 3; both clients read it (R = 3).
  2. Partition the cluster into {n1} (minority) | {n2, n3} (majority). Every node stays up.
  3. On each side a client performs OPS read-modify-write steps, each adding a new item
     (L1, L2, ... on the left; R1, R2, ... on the right) using the client's chosen R and W,
     always through a coordinator on its own side. Both sides run at the same time. Every operation's success and latency
     are recorded: this is the availability measurement.
  4. Heal. Wait until anti-entropy has brought all three replicas to the same sibling set.
  5. A client reads the siblings, applies the set-union policy and writes the result back.
  6. Verify: every replica holds exactly one version, and its value equals
         {"base"} ∪ every item whose write reached at least one replica,
     which is what the declared rule predicts. Because a coordinator stores a write
     locally before replicating it (and never rolls it back), every attempted write
     reached at least its coordinator, so the prediction is base ∪ all attempted items.
     Items from writes the client was told FAILED are counted separately.
"""

from __future__ import annotations

import argparse
import threading
import time

from common import BASE_MS, JITTER_MS, QUORUMS, RESULTS, TIMEOUT_MS, write_csv

from kvstore import policy
from kvstore.client import KVClient
from kvstore.cluster import LocalCluster
from kvstore.vclock import merge

SIDES = {"minority": ["n1"], "majority": ["n2", "n3"]}


def side_ops(client, key, side, prefix, ctx, r, w, ops, trial_id, rows):
    """Returns (attempted_items, acked_items)."""
    view = {"base"}
    attempted, acked = set(), set()
    for i in range(1, ops + 1):
        g = client.get(key, r=r)
        rows.append(dict(R=r, W=w, trial=trial_id, side=side, op="get", ok=int(g.ok),
                         latency_ms=round(g.latency_ms, 3)))
        if g.ok:
            ctx = merge(ctx, g.context)
            current, _ = policy.resolve(g.versions)
            view |= policy.as_set(current)
        item = f"{prefix}{i}"
        view.add(item)
        p = client.put(key, policy.encode(view), context=ctx, w=w)
        attempted.add(item)
        rows.append(dict(R=r, W=w, trial=trial_id, side=side, op="put", ok=int(p.ok),
                         latency_ms=round(p.latency_ms, 3)))
        if p.ok:
            acked.add(item)
            ctx = p.clock
    return attempted, acked


def converged(cluster, key):
    sets = [frozenset(v.dot for v in vs) for vs in cluster.inspect(key).values()]
    return all(s == sets[0] for s in sets), len(sets[0])


def trial(cluster, r, w, ops, trial_id):
    key = f"e2-{r}{w}-{trial_id}"
    left = KVClient({n: cluster.addrs[n] for n in SIDES["minority"]}, client_id=f"L-{key}", seed=trial_id)
    right = KVClient({n: cluster.addrs[n] for n in SIDES["majority"]}, client_id=f"R-{key}", seed=trial_id + 1)
    assert left.put(key, policy.encode({"base"}), w=3).ok
    ctx_l = left.get(key, r=3).context
    ctx_r = right.get(key, r=3).context
    rows = []

    cluster.partition(SIDES["minority"], SIDES["majority"])
    out = {}

    def run(name, client, prefix, ctx):
        out[name] = side_ops(client, key, name, prefix, ctx, r, w, ops, trial_id, rows)

    sides = [threading.Thread(target=run, args=("minority", left, "L", ctx_l)),
             threading.Thread(target=run, args=("majority", right, "R", ctx_r))]
    [t.start() for t in sides]
    [t.join() for t in sides]
    att_l, ack_l = out["minority"]
    att_r, ack_r = out["majority"]
    siblings_on = {n: len(vs) for n, vs in cluster.inspect(key).items()}
    t_heal = time.monotonic()
    cluster.heal()

    ok = False
    while time.monotonic() - t_heal < 10:
        ok, n_sib = converged(cluster, key)
        if ok:
            break
        time.sleep(0.05)
    converge_s = time.monotonic() - t_heal

    resolver = KVClient(cluster.addrs, client_id=f"resolver-{key}", seed=trial_id + 2)
    g, p, value = resolver.reconcile(key, r=3, w=3)
    for cl in (left, right, resolver):
        cl.close()
    # wait for the reconciled write to reach every replica (it was acked by W=3 already)
    final = cluster.inspect(key)
    finals = {n: [v.value for v in vs] for n, vs in final.items()}
    expected = {"base"} | att_l | att_r
    single = all(len(vs) == 1 for vs in finals.values())
    same = len({tuple(vs) for vs in finals.values()}) == 1
    final_set = policy.as_set(next(iter(finals.values()))[0]) if single else set()
    unacked_survivors = (att_l - ack_l) | (att_r - ack_r)
    summary = dict(
        R=r, W=w, trial=trial_id,
        siblings_after_heal=len(g.versions) if g.ok else -1,
        siblings_minority_before_heal=siblings_on["n1"],
        converge_s=round(converge_s, 3),
        converged=int(ok),
        resolve_put_ok=int(p.ok) if p else 1,
        acked_minority=len(ack_l), acked_majority=len(ack_r),
        unacked_items_kept=len(unacked_survivors & final_set),
        expected=" ".join(sorted(expected)),
        final=" ".join(sorted(final_set)),
        rule_holds=int(single and same and final_set == expected),
        acked_writes_all_kept=int((ack_l | ack_r | {"base"}) <= final_set),
    )
    return rows, summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=5)
    ap.add_argument("--ops", type=int, default=10, help="read-modify-write steps per side")
    a = ap.parse_args()
    rows, summaries = [], []
    with LocalCluster(timeout_ms=TIMEOUT_MS, delay_ms=BASE_MS, jitter_ms=JITTER_MS, anti_entropy_s=0.5) as c:
        tid = 0
        for r, w in QUORUMS:
            for _ in range(a.trials):
                tid += 1
                ro, s = trial(c, r, w, a.ops, tid)
                rows += ro
                summaries.append(s)
            held = sum(s["rule_holds"] for s in summaries[-a.trials:])
            print(f"E2 R={r} W={w}: rule held in {held}/{a.trials} trials", flush=True)
    write_csv(RESULTS / "e2_partition_ops.csv", rows)
    write_csv(RESULTS / "e2_partition_verify.csv", summaries)


if __name__ == "__main__":
    main()
