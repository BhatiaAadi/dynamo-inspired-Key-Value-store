---
title: "Dynamo-Inspired Store with Configurable Consistency"
subtitle: "Project Report"
header-includes:
  - \usepackage{float}
  - \floatplacement{figure}{H}
author:
  - "Aaditya Bhatia (2023114012)"
  - "Krishak Aneja (2023101106)"
---

# 1. Overview

We built a replicated key-value store inspired by Amazon Dynamo.

- Every key is held on **three replicas**.
- The client chooses the read quorum **R** and the write quorum **W** on **every request**.
  This lets it trade consistency against latency and availability without redeploying
  anything.
- Writes are versioned with **vector clocks**, so the store can tell concurrent writes
  apart from causally ordered ones.
- When a read finds concurrent versions, it returns **all** of them, and the client merges
  them with a declared conflict-resolution rule.

We then measured the store under concurrent updates and network partitions, across all
nine (R, W) combinations. We partitioned the cluster, updated the same key on both sides,
reconnected, and verified that the result matches the declared rule.

Throughout, we use a shopping cart as the running example: users add items to a cart, and
an added item must never disappear.

# 2. Design

The decisions are listed in the order a request meets them: where data lives, how
requests travel, how conflicts are detected and resolved, and how replicas converge.

## 2.1 Topology: three nodes, every node a replica

The cluster has three nodes (`n1`, `n2`, `n3`), and every node stores every key. That is
exactly "three replicas per key". Any node can **coordinate** a request, meaning it talks
to the other replicas on the client's behalf. A client on either side of a partition
therefore always has a reachable coordinator.

## 2.2 Client-chosen quorums

R and W are fields of each `get` and `put` request, not cluster settings, so quorum sizes
change per call.

- **Put(W):** the coordinator stores the version locally, sends it to the other two
  replicas, and reports success once W replicas (itself included) have it. Delivery to the
  remaining replica continues in the background.
- **Get(R):** the coordinator returns every concurrent version found in the first R
  replies.

When **R + W > N**, every read set overlaps every write set (any 2 of 3 replicas share one
with any other 2 of 3), so reads cannot miss a completed write.

**Strict quorums.** Only the key's three real replicas count towards R and W. A "sloppy"
quorum, which lets stand-in nodes count, would hide the availability cost of large R and W
during a partition, and that cost is exactly what we set out to measure.

**No rollback.** As in Dynamo, the coordinator stores a write locally before replicating
it, and does not undo it if the quorum is missed. A "failed" write therefore means
"outcome unknown", not "did not happen". Section 5 shows the consequences.

## 2.3 Detecting conflicts: vector clocks of size 3

**Per node.** Each node keeps a vector clock with one entry per node, a vector of size 3.
This is its local view of global logical time:

- coordinating a write ticks the node's own entry (`n2: 1 → 2`);
- receiving versions from another node merges their clocks (entry-wise maximum).

**Per version.** Every stored version is stamped with a size-3 vector clock. It consists
of:

- the clock the client had read before writing, i.e. which versions this write is based on;
- the event that created the version, called its **dot** (e.g. `n2#2`).

From our live demo, during a partition:

| Event | Cart contents | Vector clock |
|---|---|---|
| `n2#1` | milk | {n2:1} |
| `n1#1` | milk, eggs | {n1:1, n2:1} |
| `n1#2` | milk, eggs, jam | {n1:2, n2:1} |
| `n2#2` | milk, bread | {n2:2} |

- {n1:2, n2:1} ≥ {n1:1, n2:1} in every entry, so the jam version replaces the eggs version.
- {n1:2, n2:1} and {n2:2} are each bigger in one entry, so they are **concurrent**, and
  both are kept as **siblings**.

**Why each version also records its dot.** Plain entry-by-entry comparison has one failure
case: two clients that write **through the same node** from the same read. They get
{n2:2} and {n2:3}, which look ordered, so the first write would be silently deleted even
though the second writer never saw it.

We therefore treat version B as older than version A only if A's writer had actually read
B's creating event (`A.context[B.node] ≥ B.counter`). This is the *dotted version vector*
refinement of Dynamo's vector clocks, as used by Riak. The vector is still size 3.

To keep the rule sound, a node replicates the key's **whole current set of versions**
rather than just the new one. Any replica holding `n2#7` therefore also holds every
still-live version that `n2` created before it.

## 2.4 Resolving conflicts: declared rule = set union

A read returns all siblings. The client merges them by **set union** and writes the result
back with a clock that covers every sibling, so it replaces all of them:

```
{milk, eggs, jam} ∪ {milk, bread} = {bread, eggs, jam, milk}   written back as {n1:3, n2:2}
```

- **Why union.** It never loses an acknowledged write. It is also commutative, associative
  and idempotent, so every client gets the same answer in any order. That gives an exact,
  testable prediction.
- **Why not last-writer-wins.** It keeps the version with the later timestamp, which drops
  one side of every conflict and depends on synchronised physical clocks.
- **Known cost.** A removed item can come back if a concurrent sibling still holds it. Our
  store has no delete operation.

## 2.5 Convergence after a partition heals

- **Read repair.** A read that finds lagging replicas sends them the missing versions.
- **Anti-entropy.** Every 0.5 to 1 s, each node pulls all data from every reachable peer
  and merges it. This covers keys nobody reads, so the experiments test the store itself,
  not side effects of our verification reads.

## 2.6 Implementation

The store is written in Python 3.13 with gRPC and Protocol Buffers. Replica nodes, vector
clocks, quorum coordination, the client library and the test harness are our own code. A
suite of 22 unit and end-to-end tests runs against a real three-process cluster.

# 3. Experimental setup

**Environment.** The three nodes run as separate processes on one machine.

**Partition injection.** Each node keeps a list of blocked peers and silently drops every
message to or from them. Every node stays up and keeps serving clients on its own side,
so both sides can accept writes. Killing a process would not satisfy this requirement.

**Network delay.** Each node-to-node message is delayed by 5 ms + Uniform(0, 20) ms.
Without it, replicas on one machine update almost instantly, and stale reads would never
appear.

**Definitions.**

- **Available:** the coordinator gathered R replies (or W acknowledgements) within its
  300 ms deadline.
- **Stale read:** no returned version's vector clock contains the latest write that had
  been acknowledged before the read began.

**Experiments.**

| | What we do | What we measure |
|---|----------------------------------------|--------------------|
| **E1** | K clients read a key, then all write it at the same instant through random coordinators; a reader then reads with R. 30 trials per (R, W) at K = 4, plus a sweep of K = 1 to 16 at R = W = 2. | conflicts that exist vs conflicts a read returns |
| **E2** | Partition {n1} \| {n2, n3}. On each side, at the same time, a client does 10 read-modify-write steps, each adding an item. Heal, wait for convergence, merge, verify. 5 trials per (R, W) = 45 trials. | availability per side; whether the declared rule holds |
| **E3** | One writer updates 5 keys in sequence while 4 readers read through random coordinators, for 8 s per (R, W). | stale-read rate; read and write latency (p50, p99) |

**Hypotheses** (from our proposal):

- Larger R and W reduce stale reads, raise latency, and reduce availability during a
  partition.
- Smaller R and W do the opposite, and produce more conflicting versions.
- After reconnection, the store converges to the result the declared rule predicts.

# 4. Results

## 4.1 E1: concurrent updates

![Versions returned with 4 concurrent writers (left) and conflicts vs number of writers (right)](../results/plots/e1_concurrent_versions.png)

- **Detection is exact.** With K = 1, 2, 4, 8 and 16 concurrent writers (30 trials each),
  the store kept exactly K concurrent versions, and an R = W = 2 read returned all of them
  in every trial. No concurrent write was dropped.
- **Small quorums hide conflicts at read time; they don't prevent them.** With 4
  concurrent writers:

| Setting | Versions returned (mean, of 4) | Reads returning all 4 |
|---|---|---|
| R1W1 | 1.50 | 0 / 30 |
| R1W2 | 3.80 | 25 / 30 |
| R2W1 | 3.67 | 23 / 30 |
| every setting with R + W > N | 4.00 | 30 / 30 |

The missing versions still exist on other replicas and reach a later read through read
repair and anti-entropy. A client using small quorums may therefore merge only part of a
conflict and have to merge again later.

## 4.2 E2: availability during a partition

![Availability during a partition. Each cell is 150 operations; ✓ = all succeeded, × = all failed.](../results/plots/e2_availability.png)

- **Availability is all-or-nothing.** Every cell is 150 operations, and in each one either
  all succeeded or all failed.
- **A side succeeds exactly when it can reach at least R (or W) replicas.** The minority
  side reaches 1 replica, so only R = 1 and W = 1 work there. The majority side reaches 2.
  No side reaches 3, so **no setting using 3 works anywhere** during the partition.
- **R1W1** keeps both sides working, but both accept conflicting writes and reads can be
  stale.
- **R2W2** is the only setting that is both consistent (R + W > N) and fully available on
  the majority side, which is why it is the usual default.
- **Failure cost.** A failed operation costs the full deadline: p50 ≈ 305 ms, against
  0.4 to 22 ms on success. The partition looks like message loss.

## 4.3 E2: verifying the declared rule after reconnecting

**The declared rule held in all 45 trials.** After healing:

1. Anti-entropy brought the three replicas to the same set of versions within 0.35 to
   0.51 s on average.
2. A client read every version and merged them with set union.
3. All three replicas then held a single version equal to `{base} ∪ every item written on
   either side`, exactly as predicted.

**Every acknowledged write survived in all 45 trials.**

## 4.4 E3: stale reads and latency

![Stale-read rate for each (R, W); dashed cells have R + W > N](../results/plots/e3_stale_reads.png){width=45%}

| | W = 1 | W = 2 | W = 3 |
|---|---|---|---|
| **R = 1** | **9.37 %** | 0.39 % | 0 % |
| **R = 2** | 1.20 % | 0 % | 0 % |
| **R = 3** | 0 % | 0 % | 0 % |

There were about 1,200 to 10,900 checked reads per cell.

- **Every setting with R + W > N had zero stale reads**, as the quorum-overlap argument
  predicts.
- **Settings with R + W ≤ N do return stale data.** R1W1, which needs no overlap at all,
  is stale on about 1 read in 11. R1W2 and R2W1 (R + W = N) are stale on 0.4 % and 1.2 %.

![Read latency vs R and write latency vs W](../results/plots/e3_latency.png)

- **Each step up in R or W costs about one more network round trip.**
  - R or W = 1: the coordinator answers from its own copy, p50 ≈ 0.4 ms.
  - R or W = 2: wait for one peer, p50 ≈ 15 ms.
  - R or W = 3: wait for the slower of two peers, p50 ≈ 24 ms.
- **p99 latency is about 28 to 31 ms** for every setting that waits on a peer. That is
  bounded by the maximum injected delay of 25 ms plus processing time.

# 5. Hypotheses vs results

| Hypothesis | Result |
|--------------------|------------------------------|
| Larger R and W reduce stale reads | **Confirmed.** 9.4 % at R1W1, 0 % for every R + W > N. |
| Larger R and W raise latency | **Confirmed.** p50 0.4 → 15 → 24 ms as R or W goes 1 → 2 → 3. |
| Larger R and W reduce availability during a partition | **Confirmed.** Minority side: only R = 1 / W = 1 work. Nothing using 3 works on either side. |
| Smaller R and W: faster, more available, more stale reads | **Confirmed.** |
| Smaller R and W: more conflicting versions | **Partly contradicted.** Small W lets both sides accept conflicting writes, but a large W did not prevent conflicts (see below). And a small R makes reads return *fewer* of the conflicting versions that exist. |
| After reconnection, the store converges to the declared rule | **Confirmed in 45 / 45 trials.** |

## Observations beyond the hypotheses

**1. "Failed" writes survive.** In settings where minority-side writes fail (W ≥ 2),
the client was told every minority write had failed. Yet all 10 of those items appear in
the final value: 10 items per trial, or 20 when both sides fail.

The coordinator had already stored each write locally and never rolls back. A large W
therefore does not stop a partitioned minority from diverging, which is why the last
hypothesis is only partly true. It is also why the declared rule is stated over *versions
that reached any replica*.

**2. Sibling explosion.**

| Settings | Versions after heal |
|---|---|
| R1W1, R2W1, R3W1 | 2 (one per side) |
| R2W2, R2W3, R3W2 | 11 |
| R3W3 | 20 |

Each write is based on the client's last successful read. When reads fail, all 10 of a
side's writes come from the same old read, so all 10 are concurrent, and the store
correctly keeps every one. Union merge resolves them all in one step.

**3. Small R hides conflicts** (Section 4.1). A conflict can be only partly visible to a
single read.

# 6. Limitations

- **Single machine.** Absolute latencies reflect the injected delay (5 to 25 ms), not a
  real network. What carries over is the relative ordering between settings.
- **No deletes.** Under union merge a removed item could come back. Supporting deletes
  needs tombstones (an OR-Set).
- **Partitions only.** Nodes are partitioned but never crashed, so durability and crash
  recovery are not tested. Data is kept in memory.
- **Sample sizes.** E2 uses 5 trials per setting. Its outcomes are all-or-nothing, so more
  trials would not change them.

# 7. Reproducing the results

See `README.md`. In short: install the requirements, then run `scripts/run_all.sh` (about
6 minutes). It runs E1 to E3 and redraws every plot in `results/plots/`.
