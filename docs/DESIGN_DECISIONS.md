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

## D3. Vector clocks of size 3 (one entry per node), with each version's creating event

**Each node keeps a vector clock** with one entry per node, so a vector of size 3. This is
its local view of global logical time, as in the textbook (Fidge/Mattern) vector clock:
- when a node coordinates a write, it ticks its own entry: `V[n2] += 1`;
- when it receives versions from another node, it merges their clocks: `V = max(V, received)`.

**Every stored version carries:**
- a **context**: the vector clock the client had read before writing, i.e. which versions
  this write is based on;
- its **creating event**, also called the **dot**: the coordinating node and its logical
  time at that moment, e.g. `n2#7`.

The version's full vector clock is the context with that event applied, for example
`{n1:2, n2:7}`. That is the size-3 vector shown on every version.

**Rule:** version A supersedes version B iff A's context already contains B's creating
event (`A.context[B.node] ≥ B.counter`). Otherwise they are concurrent and both are kept.
In almost every case this gives the same answer as comparing the two full clocks entry by
entry (`≤` in every entry means older).

**Why each version also records its creating event:** comparing only full clocks fails in
one case, two clients writing **through the same node from the same read**:

```
Alice and Bob both read {n2:1}, then both write through n2
Alice → n2 ticks to 2 → {n2:2}
Bob   → n2 ticks to 3 → {n2:3}
plain comparison: {n2:2} ≤ {n2:3}, so Alice's write looks older and is DELETED
our rule: Bob's context {n2:1} does not contain n2#2, so the two are CONCURRENT, keep both
```

This is the known weakness of Dynamo's original vector clocks. The fix of keeping the
creating event next to the context is called a *dotted version vector* (Preguiça et al.,
2010). Riak, a production Dynamo-style store, uses it. The vector stays size 3.

**One more rule makes it airtight:** when a node replicates a write, it sends the key's
**whole current set of versions**, not just the new one. The node ticks its clock and
stores the version under one lock. So any replica that has `n2#7` also has every
still-live version n2 created before it. A client's context `{n2:7}` therefore never claims
an event it didn't actually see.

**How we got here.** The design took three attempts. Each earlier one lost writes in a
specific test, and each is now a regression test:
1. **Plain vector clocks, compared entry by entry.** These lose the concurrent
   same-node write above.
2. **One entry per client instead of per node.** This failed when one client wrote on
   both sides of a partition. A code review then found that a counter like `c:4` also
   claims writes 2 and 3 were seen, even when they were made across a partition.
3. **Exact per-client "seen sets".** These were correct, but they aren't the size-N
   vector clock the course expects, and they grow with the number of clients.

The final design keeps the **textbook size-3 vector** and gets correctness from the
creating event plus whole-set replication.

**Tests:**
- `test_two_writes_through_the_same_node_from_the_same_read_are_concurrent`, which also
  asserts that plain comparison gets this case wrong;
- `test_two_clients_through_the_same_node_are_both_kept`, on a live cluster;
- `test_readme_demo_plus_one_more_majority_add`;
- `test_readme_demo_then_more_majority_writes_loses_nothing`;
- `test_each_node_keeps_a_size_3_vector_clock`.

**Cost:** fixed and tiny: 3 counters per version plus one node id and counter. A node's
clock is in memory, so a crashed and restarted node would start from 0. It catches up
through anti-entropy, which merges peers' clocks into its own. Our experiments never crash
nodes (D12).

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

A read is **stale** if none of the versions it returns has, in its vector clock, the
**latest write acknowledged to the writer before the read began**. That is, no returned
clock contains that write's creating event (D3). The harness records the creating event of
each acknowledged write (the "oracle"), and every reader snapshots it just before sending
its get.

**Why this definition:** it is the standard reading of "the read did not see a completed
write", and it uses causality (vector clocks) rather than comparing values. A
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
clocks, quorum coordination, client library, partition injection and harness are all our
own code.

---


**What happens if a coordinator fails mid-write?** Not covered: our experiments partition
nodes but never crash them. With strict quorums, the client sees a failure or timeout and
may retry. A retry based on the same read is concurrent with any partial copy, so both are
kept and union merge folds them together. Nothing is lost, and the retry adds nothing new.
