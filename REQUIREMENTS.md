# Requirements: Dynamo-Inspired Store with Configurable Consistency

2026-10-17

## Intent

Build a replicated key-value store where the client chooses the quorum sizes R and W, concurrent writes are detected with vector clocks and surfaced rather than silently dropped, and a declared rule resolves them. Then measure how the quorum settings trade latency, availability, staleness and returned versions under concurrent updates and network partitions.

Source: `project.md` only. Nothing below adds scope beyond it.

## Functional requirements

The system needs six capabilities.

| ID | Requirement | Wording in project.md |
| --- | --- | --- |
| F1 | A replicated key-value store (put and get on keys). | "replicated key-value store" |
| F2 | Every key is held on three replicas. | "Run three replicas per key" |
| F3 | Read quorum R and write quorum W are configurable, and exposed as client settings. | "configurable read and write quorums"; "expose R and W as client settings" |
| F4 | Each version carries a vector clock, so concurrent writes are told apart from causally ordered ones. | "Use vector clocks to distinguish concurrent writes"; "Track concurrent versions" |
| F5 | When versions conflict, a read returns all conflicting versions to the client for explicit reconciliation. | "return conflicting versions for explicit reconciliation" |
| F6 | An explicit, declared conflict-resolution policy exists, and it is applied when the partition heals. | "support an explicit conflict-resolution policy"; "verify the declared resolution rule" |

## Experiments to run

Three scenarios are required, and the same quorum settings are compared across them.

1. **Concurrent updates.** Several writers update the same key at the same time. Observe which versions come back and whether concurrency is detected (E1).
2. **Partition, divergent writes, reconnect.** Partition the cluster, update the same key on both sides, then reconnect. Verify that the declared resolution rule produces the expected result (E2).
3. **Quorum sweep.** Repeat the runs for different R and W settings and compare them (E3).

E2 is the one project.md spells out as an ordered procedure: partition, then update the same key on both sides, then reconnect, then verify.

## Measurements and reporting

The report must compare four things, plus one named statistic, under the conditions in the experiments above.

| ID | What to report | Under which conditions | Wording in project.md |
| --- | --- | --- | --- |
| M1 | Latency | Concurrent updates and network partitions, across quorum settings | "Compare latency" |
| M2 | Availability | Concurrent updates and network partitions, across quorum settings | "availability" |
| M3 | Returned versions | Concurrent updates and network partitions, across quorum settings | "returned versions" |
| M4 | Stale-read frequency | Different quorum settings (different R and W) | "Report stale-read frequency for different quorum settings" |
| M5 | Result of the resolution check after reconnecting | The partition scenario (E2) | "verify the declared resolution rule" |

## Concepts to demonstrate

project.md lists five concepts. The work should show each one in running behavior.

- **Quorums:** R and W chosen by the client, with three replicas per key.
- **Version vectors:** used to order versions and to tell causal order from concurrency.
- **Concurrent updates:** same-key writes that the system detects and keeps as separate versions.
- **Consistency:** what a read returns, including stale reads, as R and W change.
- **Availability:** whether operations still succeed under partition, as R and W change.

## Traceability

Every sentence in project.md maps to at least one requirement and one thing you must be able to show.

| project.md sentence | Requirement | Evidence to show |
| --- | --- | --- |
| Implement a replicated key-value store with configurable read and write quorums. | F1, F3 | Put and get work; R and W can be changed |
| Track concurrent versions and support an explicit conflict-resolution policy. | F4, F6 | Concurrent versions visible; policy written down |
| Compare latency, availability, and returned versions under concurrent updates and network partitions. | M1, M2, M3, E1, E2 | Comparison results under both conditions |
| Run three replicas per key and expose R and W as client settings. | F2, F3 | Three copies per key; client passes R and W |
| Use vector clocks to distinguish concurrent writes; return conflicting versions for explicit reconciliation. | F4, F5 | Concurrent writes flagged; client receives all conflicting versions |
| Partition the cluster, update the same key on both sides, then reconnect and verify the declared resolution rule. | E2, F6, M5 | Partition run end to end; resolved value matches the rule |
| Report stale-read frequency for different quorum settings. | M4, E3 | Stale-read rate per R and W setting |
| Concepts: quorums, version vectors, concurrent updates, consistency and availability. | All | Each concept visible in the results |
