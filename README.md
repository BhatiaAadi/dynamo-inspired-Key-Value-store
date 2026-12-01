# Dynamo-Inspired Store with Configurable Consistency

A replicated key-value store: three replicas per key, a read quorum R and write quorum W
chosen by the client on every request, vector clocks to detect concurrent writes, all
conflicting versions returned to the client, and a declared set-union resolution rule
verified after network partitions heal.

- Design and the reasoning behind every choice: [`docs/DESIGN_DECISIONS.md`](docs/DESIGN_DECISIONS.md)
- Results report: [`docs/REPORT.md`](docs/REPORT.md)

## Layout

```
proto/kv.proto            gRPC API: client (Get/Put), replica (Replicate/Fetch/FetchAll), admin
kvstore/vclock.py         versions, exact causal histories (dot sets), sibling-set reduction
kvstore/policy.py         the declared conflict-resolution policy (set union)
kvstore/node.py           replica node: quorum coordination, read repair, anti-entropy,
                          partition and delay injection
kvstore/client.py         client library: per-request R/W, version construction, reconcile()
kvstore/cluster.py        start/stop a local cluster; partition, heal, inspect
kvstore/cli.py            interactive demo shell
experiments/              E1 concurrent updates, E2 partition, E3 quorum sweep, plotting
tests/                    unit tests and end-to-end tests on a real 3-process cluster
results/                  raw CSVs, summary.md, plots/
```

## Setup

```bash
uv venv --python 3.13 .venv            # or: python3.13 -m venv .venv
uv pip install --python .venv -r requirements.txt
scripts/gen_proto.sh                   # regenerate kvstore/gen/ from proto/kv.proto
.venv/bin/python -m pytest -q          # 21 tests
```

## Run the experiments

```bash
scripts/run_all.sh                     # about 6 minutes; writes results/ and results/plots/
```

Or run one experiment: `PYTHONPATH=. .venv/bin/python experiments/e2_partition.py --trials 5`.

## Live demo

Terminal 1:

```bash
.venv/bin/python -m kvstore.cluster --delay-ms 5 --jitter-ms 20
```

Terminal 2 (`.venv/bin/python -m kvstore.cli`):

```
kv> add cart milk w=3
kv> partition n1 / n2 n3
kv> add cart eggs r=1 w=1 node=n1       # minority side, W=1: accepted
kv> add cart jam r=1 w=2 node=n1        # minority side, W=2: FAILS (but is not rolled back)
kv> add cart bread r=2 w=2 node=n2      # majority side, W=2: accepted
kv> get cart r=2 node=n1                # minority side, R=2: FAILS
kv> heal
kv> inspect cart                        # after ~1 s every replica holds the same siblings
kv> get cart r=3                        # CONFLICT: 2 concurrent versions
kv> resolve cart w=3                    # set-union -> ["bread", "eggs", "jam", "milk"]
kv> inspect cart                        # one version on every replica
```

`add` is a read-modify-write: it reads with R, resolves any siblings, adds the item and
writes with W, recording the read's history as the new version's seen set. Note that `jam`
survives even though its write was reported as failed. See D5 in the design document.
