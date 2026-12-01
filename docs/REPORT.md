# Dynamo-Inspired Store with Configurable Consistency: Results

**Team:** Aaditya Bhatia (2023114012), Krishak Aneja (2023101106)

## 1. What was built

- **Store:** a replicated key-value store with **3 replicas per key** (3 nodes, each holding
  every key). Any node can coordinate a request, and node-to-node traffic uses
  gRPC/Protocol Buffers.
- **Per-request quorums:** **R and W are fields of each request**, chosen by the client,
  so no redeploy is needed to change them.
- **Versioning:** every version carries a **dot** (the client session that wrote it and
  that session's write number) and a **seen set** (exactly which writes the writer had
  read). It is a vector-clock variant that records exact causal history (D3). A version is
  discarded only if a later writer had actually read it. Everything else is kept as a
  **sibling**, and a read returns **all** siblings.
- **Declared resolution rule:** set union (D1 in
  [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md)). The client library's `reconcile()` applies
  it and writes back a version that supersedes every sibling.
- **Partition injection:** per-node blocklists that silently drop node-to-node messages
  across the cut. Every node stays up and keeps serving its side.
- **Convergence:** read repair, plus periodic anti-entropy (each node pulls from every
  reachable peer).

**Test setup for every experiment:** one machine, each node-to-node message delayed by
5 ms + Uniform(0, 20) ms (D8), coordinator deadline 300 ms. Raw data is in `results/*.csv`,
and `scripts/run_all.sh` reproduces everything.

## 2. Experiments

| ID | Scenario | Measures |
|---|---|---|
| E1 | K clients read a key, then write it at the same instant, through random coordinators; a reader then reads with R. 30 trials per (R, W) at K = 4, plus a K sweep (1 to 16) at R = W = 2. | versions returned vs true concurrent versions; latency; success |
| E2 | Partition {n1} \| {n2, n3}. On each side, at the same time, a client does 10 read-modify-write steps, each adding an item. Heal, wait for convergence, reconcile, verify. 5 trials per (R, W) = 45 trials. | availability and latency per side; whether the declared rule holds; versions after heal |
| E3 | One writer updates 5 keys in sequence while 4 readers read through random coordinators, 8 s per (R, W). | stale-read frequency; read and write latency (p50, p99) |

## 3. Results

### 3.1 Stale reads and latency across quorums (E3)

![Stale-read rate](../results/plots/e3_stale_reads.png)

| | W=1 | W=2 | W=3 |
|---|---|---|---|
| **R=1** | **9.21 %** | 0.34 % | 0 % |
| **R=2** | 1.41 % | 0 % | 0 % |
| **R=3** | 0 % | 0 % | 0 % |

About 1,200 to 10,700 checked reads per cell.

- **Every R + W > N setting had zero stale reads.** That is the quorum-overlap guarantee:
  any R replicas and any W replicas share at least one node, so the read always includes
  a replica holding the latest acknowledged write.
- **Settings with R + W ≤ N do return stale data, and how often depends on the overlap
  margin.** R1W1 (no overlap needed) is stale on about 1 in 11 reads. R1W2 and R2W1 (R + W = N)
  are stale on 0.3 % and 1.4 %. In those cases the write has to have reached only W
  replicas, and the read has to have hit one that hadn't received it yet.

![Latency](../results/plots/e3_latency.png)

- **Each step up in R or W costs about one more network round trip.**
  - With R = 1 or W = 1 the coordinator answers from its own copy: p50 ≈ 0.4 ms.
  - Waiting for one peer (R or W = 2) takes p50 ≈ 15 ms.
  - Waiting for the slower of two peers (R or W = 3) takes p50 ≈ 24 ms.
- **p99 latency is about 28 to 34 ms** for every setting that waits on a peer. That is
  bounded by the maximum injected delay (25 ms) plus processing time.

### 3.2 Concurrent updates (E1)

![Concurrent versions](../results/plots/e1_concurrent_versions.png)

- **Detection is exact.** Across the K sweep (1, 2, 4, 8, 16 concurrent writers, 30 trials
  each) the store kept exactly K concurrent versions, and an R = W = 2 read returned all
  of them in every trial. No concurrent write was dropped.
- **Small quorums hide conflicts at read time; they don't prevent them.** With 4
  concurrent writers:
  - R1W1 reads returned on average **1.5 of the 4** versions, and never all 4 (0/30).
  - R1W2 returned 3.47, and all 4 in 19/30 trials.
  - R2W1 returned 3.47, and all 4 in 18/30 trials.
  - Every R + W > N setting returned all 4 in 30/30 trials.

  The missing siblings still exist on other replicas and reach a later read through read
  repair and anti-entropy. So a client using small quorums can resolve a conflict without
  seeing all of it, then has to resolve again later.

### 3.3 Availability under partition (E2)

![Availability](../results/plots/e2_availability.png)

| Setting | Minority {n1}: read / write | Majority {n2, n3}: read / write |
|---|---|---|
| R1W1 | 100 / 100 | 100 / 100 |
| R2W2 | 0 / 0 | 100 / 100 |
| R3W3 | 0 / 0 | 0 / 0 |
| R1W3 | 100 / 0 | 100 / 0 |
| R3W1 | 0 / 100 | 0 / 100 |

The full table is in `results/summary.md`.

- **Each side succeeds exactly when it has at least R (or W) replicas.** Every success
  rate is 0 % or 100 %, as strict quorums predict. The minority side (1 replica) can only
  use R = 1 or W = 1. The majority side (2 replicas) can use up to 2. **No setting with
  R = 3 or W = 3 works anywhere during the partition.**
- **A failed operation costs the full deadline** (p50 ≈ 304 ms, against 0.4 to 22 ms when
  it succeeds), because the partition looks like message loss.
- **R2W2 is the only setting that is both consistent (R + W > N) and available on the
  majority side.** That is why it is the usual default.

### 3.4 Verifying the declared rule after the partition heals (E2)

- **Result: the declared rule held in 45 out of 45 trials.** After healing:
  1. Anti-entropy brought all three replicas to the same sibling set within **0.36 to
     0.63 s** on average.
  2. A client read every sibling and applied the set-union rule.
  3. All three replicas then held one version equal to `{base} ∪ every item written on
     either side`.
- **Every acknowledged write survived in every trial (45/45).**

Two observations go beyond the hypotheses.

**1. A strict quorum doesn't stop a minority side from diverging.** In settings where
minority writes fail (W ≥ 2), the client was told every minority write failed. Yet all
10 of those items appear in the final value (column `unacked items kept` = 10, or 20 when
both sides fail). The coordinator stored each one locally before missing its quorum, and
writes aren't rolled back (D5). This is why the rule is stated over *versions that reached
any replica*. It also means "failed" should be read as "outcome unknown", not "did not
happen".

**2. Writes made without being able to read produce many siblings.**

| Setting | Siblings after heal |
|---|---|
| R1W1, R2W1, R3W1 | 2 (one per side) |
| R2W2, R2W3, R3W2 | 11 |
| R3W3 | 20 |

The client builds each write from its last successful read. When neither reads nor writes
succeed, all 10 of a side's writes come from the same old read, so all 10 are concurrent.
The store is right to keep them all. A version is dropped only if its writer had seen it,
and none of these writers saw the others. This is the "sibling explosion" problem known
from Dynamo-style stores. Union merge resolves all of them in one step.

## 4. Hypotheses vs results

| Hypothesis (from the writeup) | Verdict |
|---|---|
| Larger R and W reduce stale reads | **Confirmed.** 9.2 % → 0 %; 0 % for every R + W > N. |
| Larger R and W raise latency | **Confirmed.** p50 0.4 → 15 → 24 ms per extra replica waited on. |
| Larger R and W reduce availability during a partition | **Confirmed.** Minority side: only R1/W1 work. Majority side: nothing with 3 works. |
| Smaller R and W: faster, more available, more stale reads | **Confirmed.** |
| Smaller R and W: more conflicting versions | **Partly contradicted.** Small W lets both sides *accept* conflicting writes, but large W didn't prevent conflicts: failed minority writes still diverge (no rollback). Small R actually makes reads return **fewer** of the existing conflicting versions (1.5 of 4 at R1W1). |
| After reconnecting, the store converges to what the declared rule predicts | **Confirmed in 45/45 trials.** |

## 5. Limitations

- **Single machine with modelled delay.** Absolute latencies reflect the injected delay
  (5 to 25 ms), not a real network. What carries over is the relative ordering between
  settings.
- **No deletes.** Under union merge a removed item could come back. Fixing that needs an
  OR-Set with tombstones (D1).
- **Partitions only, no crashes.** Nodes are partitioned but never crashed, so durability
  and crash recovery are not tested (D12).
- **Fixed sample sizes.** E2 uses 5 trials per setting. Its outcomes are deterministic
  (0 % or 100 %, 45/45), so more trials would not change them. E1 and E3 use 30 trials and
  8 s per setting respectively.
