Dynamo-Inspired Store with Configurable Consistency
Implement a replicated key-value store with configurable read and write quorums. Track concur-
rent versions and support an explicit conflict-resolution policy. Compare latency, availability, and
returned versions under concurrent updates and network partitions. Run three replicas per key
and expose R and W as client settings. Use vector clocks to distinguish concurrent writes; return
conflicting versions for explicit reconciliation. Partition the cluster, update the same key on both
sides, then reconnect and verify the declared resolution rule. Report stale-read frequency for
different quorum settings. Concepts: quorums, version vectors, concurrent updates, consistency
and availability.