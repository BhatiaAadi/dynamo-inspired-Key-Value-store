# Dynamo-Inspired Store with Configurable Consistency

**Team:** Aaditya Bhatia (2023114012), Krishak Aneja (2023101106)

A replicated key-value store with:

- three replicas per key;
- a read quorum R and a write quorum W chosen by the client on every request;
- size-3 vector clocks (one entry per node) to detect concurrent writes;
- all conflicting versions returned to the client;
- a declared set-union resolution rule, verified after network partitions heal.

- **Report:** [`docs/REPORT.pdf`](docs/REPORT.pdf)
- **Presentation:** [`slides/slides.pdf`](slides/slides.pdf)

## Layout

```
proto/kv.proto            gRPC API: client (Get/Put), replica (Replicate/Fetch/FetchAll), admin
kvstore/vclock.py         size-3 vector clocks (one entry per node), versions, sibling sets
kvstore/policy.py         the declared conflict-resolution policy (set union)
kvstore/node.py           replica node: quorum coordination, read repair, anti-entropy,
                          partition and delay injection
kvstore/client.py         client library: per-request R and W, reconcile()
kvstore/cluster.py        start/stop a local cluster; partition, heal, inspect
kvstore/cli.py            interactive demo shell
kvstore/gen/              generated gRPC stubs
experiments/              E1 concurrent updates, E2 partition, E3 quorum sweep, plotting
tests/                    unit tests and end-to-end tests on a real 3-process cluster
results/                  raw CSVs, summary.md, plots/
scripts/                  run_all.sh (all experiments), gen_proto.sh (regenerate stubs)
```

## Setup

Requires Python 3.10 or newer (tested on 3.13).

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest -q          # 22 tests, about 7 s
```

The generated stubs are included. Run `scripts/gen_proto.sh` only if you change
`proto/kv.proto`.

## Run the experiments

```bash
scripts/run_all.sh                     # about 6 minutes; rewrites results/ and results/plots/
```

To run a single experiment:

```bash
PYTHONPATH=. .venv/bin/python experiments/e2_partition.py --trials 5
```

## Live demo

Terminal 1:

```bash
.venv/bin/python -m kvstore.cluster --delay-ms 5 --jitter-ms 20
```

Terminal 2, running `.venv/bin/python -m kvstore.cli`:

```
kv> add cart milk w=3
kv> partition n1 / n2 n3
kv> add cart eggs r=1 w=1 node=n1       # minority side, W=1: accepted
kv> add cart jam r=1 w=2 node=n1        # minority side, W=2: FAILS (but is not rolled back)
kv> add cart bread r=2 w=2 node=n2      # majority side, W=2: accepted
kv> get cart r=2 node=n1                # minority side, R=2: FAILS
kv> heal
kv> inspect cart                        # after ~1 s every replica holds the same 2 versions
kv> get cart r=3                        # CONFLICT: 2 concurrent versions
kv> resolve cart w=3                    # set union -> ["bread", "eggs", "jam", "milk"]
kv> inspect cart                        # one version on every replica
```

`inspect` shows each node's own vector clock, and each version's vector clock.

`add` is a read-modify-write:

1. it reads with R and merges any concurrent versions;
2. it adds the item;
3. it writes with W, passing the read's vector clock so the coordinating node can stamp the
   new version.

Note that `jam` survives even though its write was reported as failed: the coordinator had
already stored it, and writes are never rolled back.
