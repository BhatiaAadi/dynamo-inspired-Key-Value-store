# Functional Requirements: Dynamo-Inspired Store with Configurable Consistency

Source: `project.md` only. No scope is added beyond it.

## FR1. Replicated key-value store
The system stores key-value pairs and supports reading and writing them by key.
*(project.md: "replicated key-value store")*

## FR2. Three replicas per key
Every key is held on three replicas.
*(project.md: "Run three replicas per key")*

## FR3. Configurable quorums as client settings
- The read quorum R and the write quorum W are configurable.
- R and W are exposed as client settings, so the client chooses them.

*(project.md: "configurable read and write quorums"; "expose R and W as client settings")*

## FR4. Version tracking with vector clocks
- Every stored version carries a vector clock.
- The system uses the clocks to distinguish concurrent writes from causally ordered ones.
- Concurrent versions of a key are tracked, not overwritten.

*(project.md: "Use vector clocks to distinguish concurrent writes"; "Track concurrent versions")*

## FR5. Conflicting versions returned to the client
When a read finds conflicting (concurrent) versions, the system returns the conflicting versions to the client so the client can reconcile them explicitly.
*(project.md: "return conflicting versions for explicit reconciliation")*

## FR6. Explicit conflict-resolution policy
- The system supports an explicit, declared conflict-resolution policy.
- The policy is applied to conflicting versions, and its outcome is verifiable.

*(project.md: "support an explicit conflict-resolution policy"; "verify the declared resolution rule")*

## FR7. Network partition and reconnection
The cluster can be partitioned, the same key can be updated on both sides of the partition, and the cluster can be reconnected. After reconnecting, the declared resolution rule is verified against the result.
*(project.md: "Partition the cluster, update the same key on both sides, then reconnect and verify the declared resolution rule")*

## FR8. Comparison and reporting output
The system produces the data needed to compare and report, for different quorum settings, under concurrent updates and network partitions:
- latency
- availability
- returned versions
- stale-read frequency

*(project.md: "Compare latency, availability, and returned versions under concurrent updates and network partitions"; "Report stale-read frequency for different quorum settings")*

## Summary

| ID | Capability |
| --- | --- |
| FR1 | Replicated key-value store |
| FR2 | Three replicas per key |
| FR3 | R and W as client settings |
| FR4 | Vector clocks and concurrent-version tracking |
| FR5 | Return conflicting versions for reconciliation |
| FR6 | Declared conflict-resolution policy |
| FR7 | Partition, divergent updates, reconnect, verify rule |
| FR8 | Latency, availability, returned versions, stale-read frequency |
