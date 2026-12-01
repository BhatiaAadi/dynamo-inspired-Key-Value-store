# Dynamo-Inspired Store with Configurable Consistency

**Team**

| Name | Roll Number |
| --- | --- |
| Aaditya Bhatia | 2023114012 |
| Krishak Aneja | 2023101106 |

## 1. Project Description

This project implements a replicated key-value store inspired by Amazon Dynamo. Every key is held on three replicas. The client chooses the read quorum (R) and write quorum (W) for each request, which lets it trade consistency against latency and availability.

Writes carry vector clocks, so the store can tell concurrent updates apart from causally ordered ones. When a read finds concurrent versions, the store returns all of them to the client for explicit reconciliation instead of silently discarding any. A declared conflict-resolution policy defines how those versions are resolved.

We then compare the store's behavior under concurrent updates and network partitions. We partition the cluster, update the same key on both sides, reconnect, and verify that the declared resolution rule holds. The comparison is repeated across R and W settings.

## 2. Goals

1. **Replicated store.** Build a key-value store with put and get, holding three replicas per key.
2. **Client-set quorums.** Expose R and W as client settings, so quorum sizes change per request without redeploying the cluster.
3. **Concurrency detection.** Use vector clocks to distinguish concurrent writes from ordered ones, and track concurrent versions.
4. **Explicit reconciliation.** Return conflicting versions to the client rather than dropping any.
5. **Declared resolution policy.** Support an explicit conflict-resolution policy and verify it after a partition heals.
6. **Measured trade-offs.** Compare latency, availability and returned versions under concurrent updates and partitions, and report stale-read frequency for different quorum settings.

The concepts the project demonstrates are quorums, version vectors, concurrent updates, consistency and availability.

## 3. Tools and Technologies

- **Language and RPC:** Python with gRPC and Protocol Buffers, for client-to-node and node-to-node calls.
- **Approach:** standard, widely available technologies only, with the system implemented from scratch: replica nodes, vector-clock versioning, quorum coordination, client library and test harness.
- **Partition injection:** a controlled mechanism that blocks communication between groups of nodes while every node stays alive and writable. A crashed process does not meet the requirement, because both sides must accept writes.
- **Measurement and plotting:** scripts that run the scenarios, record latency, success rate, returned versions and stale reads, and plot the results.

## 4. Special System Requirements

No special computing resources are needed. The cluster runs as several local processes on one machine, and no remote compute environment is required. The only constraint is a Python version supported by the pinned gRPC packages.

## 5. Expected Outcomes

**Deliverables**

- A working replicated key-value store with three replicas per key and per-request R and W.
- Vector-clock versioning that flags concurrent writes and returns all conflicting versions to the client.
- A written, declared conflict-resolution policy, with a client-side reconciliation path that applies it.
- A repeatable partition experiment: partition, update the same key on both sides, reconnect, and verify that the outcome matches the declared rule.
- A results report with plots covering latency, availability, returned versions and stale-read frequency across R and W settings.

**Expected results**

- Larger R and W reduce stale reads but raise latency, and they reduce availability during a partition.
- Smaller R and W do the opposite: faster and more available, but more stale reads and more conflicting versions.
- After reconnection, the store converges to the result the declared resolution rule predicts.

These expectations are hypotheses to test. The measured results will confirm or contradict them.
