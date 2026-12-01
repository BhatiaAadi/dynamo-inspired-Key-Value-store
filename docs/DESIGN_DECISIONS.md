# Design Decisions

Each decision below lists what we chose, what we rejected, and the argument for it. The
last section has short answers to the questions an evaluator is most likely to ask.

---

## D1. Conflict-resolution policy: set union, applied by the client

**Declared rule.** Every value is read as a set of items (a JSON array of strings is that
set; any other string `s` is the one-item set `{s}`). When a read returns concurrent
versions, the client resolves them to the **union of their sets** and writes the result back
as a version that supersedes all of them.

**Prediction it lets us verify.** After a partition heals, the key converges to
`base ∪ (every item written on either side that reached at least one replica)`.

**Rejected:**
- *Last-writer-wins by timestamp.* It throws away one side of every conflict, which
  contradicts goal 4 ("return conflicting versions rather than dropping any"). It also
  makes vector clocks pointless: if the store picks a winner by wall-clock time it never
  needs to know what was concurrent. And physical clocks on different machines disagree,
  so "last" is not even well defined.
- *Server-side automatic merge.* The writeup asks for *explicit* reconciliation by the
  client, so the server keeps siblings and the client resolves them.

**Why union is easy to defend:**
- It is **commutative, associative and idempotent**. Any client resolving the same
  siblings, in any order, any number of times, gets the same answer, so the outcome is
  deterministic and checkable.
- It **never loses an acknowledged write.** That is the guarantee Dynamo's shopping cart
  was built for ("add to cart" must never disappear).
- The check after a partition is exact set equality, not a judgement call.

**Known cost (state it before you're asked):** a removed item can come back, because a
concurrent sibling that still holds it gets merged in. Dynamo's paper reports the same
behaviour for deleted cart items. Handling removals properly needs tombstones or an
OR-Set CRDT, which is outside our scope. Our store has no delete operation.

---

## D2. Topology: 3 nodes, every node holds every key, any node coordinates

**Rejected:** a consistent-hashing ring with more than 3 nodes and a 3-node preference list.

**Why:**
- With N = 3 replicas per key and 3 nodes, every node is a replica of every key, which is
  exactly "three replicas per key".
- Consistent hashing is about **partitioning data for scale**. Our goals are about
  **consistency under replication**: quorums, versions, conflicts and partitions. A ring
  would add code and moving parts without changing any of the measured behaviour, since a
  key would still have exactly three replicas.
- Any node can coordinate, so a client on either side of a partition always has a
  reachable coordinator. That is what lets both sides accept writes.

---

## D3. Versions record exactly which writes their writer had read

Every version carries two things:
- a **dot** `(actor, n)`: the client session that wrote it and that session's n-th write
  to this key. The actor is the client id plus a random per-session suffix, so a restarted
  client never reuses a dot.
- a **seen set**: the exact set of dots the writer had read, directly or transitively,
  before writing.

**A supersedes B iff B's dot is in A's seen set**, meaning A's writer had read B. Anything
else is concurrent and both are kept. A read returns the surviving versions plus the union
of their histories (seen set + own dot). The client passes that back as the seen set of its
next write.

The seen set is stored compactly per actor as a contiguous run `1..base` plus a short list
of extra counters above it. When one session writes a key in sequence, which is the normal
case, there are no extras, and the set is exactly an ordinary vector-clock entry. Extras
appear only around partitions and concurrent writes.

This design took three attempts. Each earlier one silently lost writes in a specific
scenario, and each is now a regression test.

**Rejected (1): node-id actors**, where the coordinator increments its own entry, as in
the original Dynamo paper. Two clients that write the same key **concurrently through the
same coordinator** can't be told apart: the coordinator either gives both writes the same
clock or makes one look newer, and either way one write is silently discarded. Riak hit
exactly this problem.

**Rejected (2): plain per-client vector clocks** (`new = read clock ⊔ {client: counter+1}`).
One client that writes once on each side of a partition gets `{c:2}` and `{c:3}`. The
second looks newer, so the first is dropped, even though the second write was based on a
read that never contained the first. Our own tests caught this.

**Rejected (3): a dot plus a max-counter context** (`A supersedes B iff
A.context[B.actor] ≥ B.n`). This fixed (2), but a code review found a deeper case: a counter
of 4 claims "I've read writes 1 to 4", and that isn't true when writes 2 and 3 were made on
the other side of a partition. In the README demo plus one more majority-side add, `eggs`
and `jam` vanished after the partition healed. In general, a counter can't represent a
history with gaps. An exact seen set can.

**Why it's easy to defend:** goals 3 and 4 require every concurrent write to be detected
and kept. With an exact seen set this holds by definition: **a version is discarded only
if a later writer had actually read it.** Tests:
- `test_reading_a_later_write_does_not_imply_reading_earlier_ones`
- `test_readme_demo_plus_one_more_majority_add`
- `test_readme_demo_then_more_majority_writes_loses_nothing` (on a live cluster)
- `test_reused_dot_is_rejected_not_silently_dropped`

As a safety net, the coordinator also refuses a write that reuses an existing dot for a
different value.

**Cost:**
- The seen set has one entry per client session that has written the key, plus extras for
  writes made without reading each other. That is small at our scale.
- Real systems keep this bounded by generating dots on the replicas: a server-side
  dotted version vector, as in Riak 2.0, where every node holds a contiguous history of its
  own dots. We kept client-generated dots because they make the "who had read what"
  question explicit and easy to test.

---

## D4. Strict quorums (no sloppy quorum, no hinted handoff)

**Why:** the project is about measuring the trade-off between consistency and
availability. A sloppy quorum hides that trade-off: it counts writes stored on substitute
nodes, which inflates availability during partitions. It also breaks the `R + W > N`
overlap guarantee, so stale reads become possible even at R = W = 2. With strict quorums
the results are easy to interpret: an operation succeeds only if R (or W) of the key's
*real* replicas answer.

---

## D5. The coordinator writes locally first and never rolls back

This follows Dynamo: the coordinator stores the new version, sends it to the other
replicas, and acknowledges once W replicas, including itself, have it. If the deadline
passes first, the client gets a **failure, but the version is not undone** on the replicas
that already stored it.

**Why:** rolling back would need a two-phase commit, which blocks during partitions and is
exactly what Dynamo-style systems avoid. We report the consequence instead of hiding it:
in the partition experiment, writes the client was told **failed** still reappear after
healing (column `unacked items kept`). The declared rule is therefore stated over
*versions that reached any replica*, not over *writes that were acknowledged*. The
guarantee we promise, and verify, is the weaker but honest one: **every acknowledged write
survives**.

---

## D6. Request paths

- **Put(W):** store locally, send to the other 2 replicas in parallel, and return when W
  acks have arrived (local write included). Delivery to the remaining replicas keeps going
  in the background.
- **Get(R):** read locally, ask the other 2 replicas in parallel, and return the maximal
  versions of the first R replies (all concurrent siblings). If those replies disagree,
  **read repair** later pushes the merged sibling set to the replicas that were behind.
- **Valid values:** R and W must be in 1..3 and are fields of **each request**. Nothing is
  configured cluster-wide, so changing quorums needs no redeploy (goal 2).

---

## D7. Partition injection: per-node blocklists set over an admin RPC

Each node keeps a set of blocked peers. A message to a blocked peer is **silently dropped**:
the sender only finds out when its deadline expires, as it would on a real network.
Incoming messages from a blocked peer are rejected as well, so the partition is
symmetric. The harness sets the blocklists through `Admin.SetPartition`. Healing sets them
back to empty.

**Rejected:**
- *Killing a process.* The writeup rules this out: both sides must stay alive and
  writable.
- *OS firewall rules (`pfctl`, `iptables`).* They need root and differ between macOS and
  Linux. Because every node runs on 127.0.0.1, they also can't easily separate node-to-node
  traffic from client-to-node traffic.

**Why it's valid:** clients still reach the nodes on their own side, every node keeps
serving, and messages across the cut are lost. That is the definition of a network
partition. Modelling it as **loss rather than a refused connection** means failed
operations take the full deadline, as they would in practice, so the latency numbers
during partitions are realistic.

---

## D8. Artificial network delay: each message takes 5 ms + Uniform(0, 20) ms

On loopback a message takes about 0.2 ms, so replicas would apply each write almost
instantly. Stale reads and in-flight conflicts would then never show up, and the effect of
R and W would be unmeasurable. The delay is added once per node-to-node RPC, as a one-way
delay plus an immediate reply, and the same model is used in every experiment. The jitter
matters: it makes replicas receive writes at different times, which is what makes stale
reads happen. The delay can be changed at runtime (`Admin.SetDelay`).

---

## D9. Convergence: read repair plus periodic anti-entropy

Each node pulls the full contents of every reachable peer at a fixed interval (0.5 s in E2,
1 s elsewhere) and merges them with the same sibling rule used everywhere else.

**Why:** read repair only fixes keys that someone reads. Anti-entropy makes the two sides
of a healed partition converge even if no client touches the key, so the verification
step checks the store's own behaviour, not something our test read triggered.

**Rejected:** Merkle trees. Dynamo uses them to avoid shipping unchanged data across a
large keyspace. Our experiments use a few hundred keys, so a full pull is simpler and
obviously correct. Merkle trees only become necessary at scale.

---

## D10. What "stale read" means and how we measure it

A read is **stale** if none of the versions it returns has, in its history, the **latest
write acknowledged to the writer before the read began**. A version's history is its own
dot plus its seen set (D3). The harness records the dot of each acknowledged write (the
"oracle"), and every reader snapshots it just before sending its get.

**Why this definition:** it is the standard reading of "the read did not see a completed
write", and it uses causality (each version's history) rather than comparing values. A
write still in flight at the moment of the read doesn't count against the store, because
no system can be expected to return a write that hasn't completed yet.

---

## D11. What "availability" means

An operation is **available** if the coordinator gathers R replies (or W acks) within its
deadline (300 ms). We report the success percentage per side of the partition and per
(R, W).

---

## D12. Scope we deliberately left out

| Feature | Why it's out |
|---|---|
| Persistence to disk | Nodes never crash in our experiments (partitions keep them alive), so durability is never tested. |
| Delete / tombstones | Not required, and it interacts badly with union merge (D1). |
| Consistent hashing, virtual nodes | See D2. |
| Sloppy quorum, hinted handoff | See D4. |
| Merkle trees | See D9. |
| Membership / gossip | Membership is fixed at 3 nodes. Dynamic membership is a separate topic. |

---

## D13. Stack

Python 3.13, gRPC + Protocol Buffers (versions pinned in `requirements.txt`), matplotlib
for plots, and pytest. These are standard libraries only. The replica nodes, vector
clocks (exact causal histories), quorum coordination, client library, partition injection and harness are all our
own code.

---

## Likely eval questions and short answers

**Why does R + W > N prevent stale reads?** Any R replicas and any W replicas must share at
least one node (pigeonhole: R + W > N). The read quorum therefore always contains a replica
that has the latest acknowledged write, and the coordinator returns the maximal version.
Our E3 measures 0 % stale reads on every R + W > N cell.

**Then why ever pick R + W ≤ N?** Latency and availability. A small R or W means waiting
for fewer (and faster) replies, and the operation keeps working when fewer replicas are
reachable. E3 shows the latency cost and E2 shows the availability cost.

**Why do the R = 3 or W = 3 settings fail on both sides of the partition?** No side can
reach 3 replicas. Strict quorums (D4) trade availability for the overlap guarantee.

**How do you know two writes are concurrent and not just close in time?** Concurrency is
decided by causal history, not time. A and B are concurrent exactly when neither one's seen
set contains the other's dot, which means neither writer had read the other's write.

**A client was told its write failed, yet the item is in the final value. Bug?** No. The
coordinator stored it before the quorum failed, and Dynamo-style stores don't roll back
(D5). The guarantee is that acknowledged writes are never lost. A failed write means
"unknown outcome", not "did not happen". We measure and report this effect.

**Why not last-writer-wins?** It drops data, and it depends on synchronised clocks. See D1.

**Isn't union merge wrong for deletes?** Yes. Removed items can come back (D1). The fix is
an OR-Set CRDT with tombstones, and we name it as future work.

**Why is your partition "real" if everything is on one machine?** A partition is a
property of message delivery, not of physical machines. Messages across the cut are
dropped, both sides keep serving and accepting writes, and clients on each side reach only
their own side (D7).

**What happens if a coordinator fails mid-write?** Not covered: our experiments partition
nodes but never crash them. With strict quorums, the client sees a failure or timeout and
may retry. A retry based on the same read is concurrent with any partial copy, so both are
kept and union merge folds them together. Nothing is lost, and the retry adds nothing new.
