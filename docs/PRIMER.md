# Primer: Concepts Behind the Project

Read this before [REPORT.md](REPORT.md) and [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).
Part 1 defines the concepts the project depends on. Part 2 explains what the project does,
using them.

---

# Part 1: Concepts

## 1. Key-value store

It works like a Python dictionary that lives on servers. There are two operations:

- `put(key, value)` stores a value, for example `put("cart", "milk")`.
- `get(key)` reads it back.

## 2. Replication and replicas (N)

If the data lives on one server and that server dies, the data is gone. So each key is
copied onto several servers, and each copy is a **replica**. **N** is the number of copies.

In this project **N = 3**: three nodes (`n1`, `n2`, `n3`), and each one holds a copy of
every key.

## 3. Coordinator

When a client sends a request, whichever node receives it becomes the **coordinator** for
that request. It talks to the other replicas on the client's behalf and reports back. In
this project any node can coordinate.

## 4. Quorum (R and W)

This is the central idea of the project.

A **quorum** is the minimum number of members that must take part for a decision to
count, as in a committee vote. Here:

- **W (write quorum):** how many replicas must confirm they stored a write before the
  client is told "success".
- **R (read quorum):** how many replicas must answer a read before the result goes back to
  the client.

The coordinator always sends a write to all 3 replicas. W only decides **how many
confirmations it waits for** before answering the client. The rest keep arriving in the
background.

**Why the choice matters:**

| | Speed | Risk |
|---|---|---|
| Small R or W (= 1) | Fast: wait for one reply, usually the coordinator's own copy | May read a copy that hasn't received the latest write yet |
| Large R or W (= 3) | Slow: wait for the slowest replica | Fails if any replica can't be reached |

### The key rule: R + W > N

With N = 3, take W = 2 and R = 2:

```
replicas:        n1   n2   n3
write stored on: [n1   n2]        (W = 2)
read asks:            [n2   n3]   (R = 2)
                       ^ overlap: n2 has the new write
```

Any 2 replicas and any other 2 replicas out of 3 **must share at least one** (the
pigeonhole principle). So every read includes at least one replica that has the latest
successful write.

- **R + W > N:** reads always see the latest successful write.
- **R + W ≤ N** (say R = 1, W = 1): the read and the write can land on different
  replicas, and the read can miss the new value.

## 5. Stale read

A **stale read** is a read that returns old data even though a newer write had already
been reported as successful before the read started. One of the main measurements is how
often this happens for each R/W combination.

## 6. Consistency vs availability

- **Consistency:** every read sees the latest successful write.
- **Availability:** every request gets a successful answer, even when parts of the system
  can't talk to each other.

You can't have both perfectly when the network breaks. This is the **CAP theorem**: during
a network **P**artition, you must choose between **C**onsistency and **A**vailability.

In this project, R and W are the dial between the two:

- Large R/W leans toward consistency.
- Small R/W leans toward availability.

## 7. Network partition

A **partition** is when the network splits the servers into groups that can't reach each
other, but **every server is still running**. In our tests:

```
  [ n1 ]   ✂   [ n2   n3 ]
 minority       majority
```

Clients on the left can only reach `n1`. Clients on the right can only reach `n2` and `n3`.

This is different from a crash. A crashed node accepts nothing, but in a partition **both
sides keep accepting writes**, which is how the two sides end up with different data.

## 8. Concurrent writes and "happened-before"

- Write B **happened after** write A if B's writer had read A before writing. B then
  replaces A.
- Two writes are **concurrent** if neither writer had read the other's write. Neither
  replaces the other: it's a **conflict**.

"Concurrent" is about **who had read what**, not about clock time. Two writes an hour
apart are still concurrent if they were on opposite sides of a partition and never saw
each other.

## 9. Tracking "who had read what": vector clocks and our version

### Classic vector clocks

A vector clock is a small table of write counters, one per writer:

```
Alice writes "milk"                       → {Alice:1}
Bob reads it, then writes "milk,bread"    → {Alice:1, Bob:1}   (Bob had read Alice's write)
```

Comparing two clocks gives one of two answers:

- **One is ≥ the other in every entry:** that one is newer, and the older version can be
  thrown away.
- **Each is bigger in some entry:** they are concurrent, so keep both.

```
{Alice:1, Bob:1}  vs  {Alice:1, Carol:1}
Bob's write is bigger in Bob's entry; Carol's write is bigger in Carol's → CONCURRENT
```

### What this project uses: a vector of size 3

The vector has **one entry per node** (`n1`, `n2`, `n3`), so it is always size 3.

- **Each node** keeps its own vector clock: its local view of global logical time.
  - When it coordinates a write, it ticks its own entry (`n2: 1 → 2`).
  - When it receives versions from another node, it takes the entry-wise max.
- **Each version** is stamped with a size-3 vector clock: what the writer had read, plus
  the event that created it.

From the live demo:

```
milk                  {n2:1}
milk, eggs, jam       {n1:2, n2:1}   ← written on the n1 side of the partition
milk, bread           {n2:2}         ← written on the n2/n3 side
```

`{n1:2, n2:1}` vs `{n2:2}`: the first is bigger in n1 and the second is bigger in n2, so
they are **concurrent** and both are kept. The merged cart is written back with
`{n1:3, n2:2}`, which is ≥ both, so it replaces them.

**One refinement:** each version also remembers *which* event created it (e.g. `n2#2`).
Without it, two clients writing through the **same** node from the same read get `{n2:2}`
and `{n2:3}`. Those look ordered, and the first write would be deleted. With the creating
event recorded, the store sees that the second writer never read the first, so it keeps
both. This is called a *dotted version vector*, and it's what Riak (a production
Dynamo-style store) uses. The vector is still size 3. Full story: D3 in
[DESIGN_DECISIONS.md](DESIGN_DECISIONS.md).

## 10. Siblings, reconciliation and the resolution policy

- **Siblings:** when the store holds concurrent versions of one key, it keeps all of them.
  It never silently picks one.
- **Reconciliation:** a `get` returns all the siblings. The **client** merges them and
  writes the merged value back.
- **Resolution policy:** the declared rule for merging. Ours is **set union**:

  ```
  {milk, eggs}  +  {milk, bread}  →  {bread, eggs, milk}
  ```

  The common alternative, **last-writer-wins**, keeps whichever write has the later
  timestamp and throws the other away, so data is lost.

## 11. Eventual consistency, read repair and anti-entropy

After a partition heals, the replicas disagree. Two background mechanisms bring them back
into agreement, which is called **convergence**:

- **Read repair:** when a read notices some replicas are behind, it sends them what they're
  missing.
- **Anti-entropy:** every node periodically pulls everything from its peers and merges it,
  even for keys nobody reads.

**Eventual consistency** means that if writes stop, all replicas end up the same.

## 12. Measurement terms

- **Latency:** how long one request takes.
  - **p50** is the median: half of requests are faster than this.
  - **p99** is the time 99 % of requests finish within: the slow tail.
- **Availability %:** the share of requests that succeeded before the deadline (300 ms in
  our setup).
- **gRPC / Protocol Buffers:** the library the nodes and clients use to call each other over
  the network. `proto/kv.proto` defines the messages.

---

# Part 2: What the project does

## The system

- 3 node processes run on one machine, and every key lives on all 3.
- A client calls `put` or `get` on any node and **chooses R and W on every call**.
- Every version records who wrote it and exactly what its writer had read. If writes
  conflict, `get` returns all versions, and the client merges them with set union.
- Two problems are injected on purpose:
  - **network delay** (5 to 25 ms per message), because on one machine messages arrive
    almost instantly and stale reads would never appear;
  - **partitions** (cutting `n1` off from `n2` and `n3`).

## The whole project in one story

This is the live demo in the [README](../README.md):

1. The cart holds `{milk}` on all 3 replicas.
2. Partition: `n1` | `n2 n3`.
3. On `n1`, a client adds `eggs` with W = 1. **Success**: `n1` alone is enough.
4. On `n1`, a client adds `jam` with W = 2. **Failure**: `n1` can't reach a second replica.
   But `n1` already stored `jam` locally, and writes are never undone.
5. On `n2`, a client adds `bread` with W = 2. **Success**: `n2` and `n3` confirm.
6. Heal the partition. Anti-entropy spreads everything. All replicas now hold **2
   siblings**: `{milk, eggs, jam}` and `{milk, bread}`.
7. A client reads, sees the conflict, merges with union to get
   `{bread, eggs, jam, milk}`, and writes it back. All 3 replicas agree again.

## The three experiments

| Experiment | Question | Answer |
|---|---|---|
| **E3** quorum sweep | How do R and W affect stale reads and speed? | Every R + W > N setting had **0 % stale reads**. R = 1, W = 1 was stale about **9 %** of the time. Each extra replica waited on costs about 10–15 ms. |
| **E1** concurrent writers | Does the store catch every conflict? | Yes: 4 concurrent writers gave 4 siblings, and 16 gave 16. But a small R *shows* only some of them on a given read. |
| **E2** partition | What still works during a partition, and does the merge rule hold after healing? | The `n1` side only works with R = 1 or W = 1. Nothing with R = 3 or W = 3 works anywhere. The rule held in **45 of 45** trials. |

## The surprising finding

A write the client was told had **failed** (like `jam`) still shows up after healing. The
node had already stored it, and writes are never rolled back. So "failed" really means
"outcome unknown". This is how Dynamo itself behaves, and it's a good point to raise in
the eval.

---

# Suggested reading order

1. Run the demo in the [README](../README.md) once, and watch each step happen.
2. Read [REPORT.md](REPORT.md). Sections 1–3 should make sense now.
3. Read [DESIGN_DECISIONS.md](DESIGN_DECISIONS.md). The Q&A at the end is what evaluators
   are likely to ask.
