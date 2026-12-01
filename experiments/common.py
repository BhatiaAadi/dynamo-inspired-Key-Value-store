"""Shared settings and helpers for the experiments."""

from __future__ import annotations

import csv
import itertools
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"
N = 3
QUORUMS = list(itertools.product(range(1, N + 1), range(1, N + 1)))  # (R, W)

# Network model used by every experiment: each node-to-node message takes
# BASE_MS + Uniform(0, JITTER_MS). On one machine the real network adds ~0.2 ms, so
# without this every replica would apply every write almost instantly and the
# consistency effects of R and W would be invisible.
BASE_MS = 5.0
JITTER_MS = 20.0
TIMEOUT_MS = 300.0  # coordinator deadline for gathering R replies / W acks


def write_csv(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("")
        return
    keys = list(rows[0])
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)


def write_json(path: Path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, sort_keys=True))


def pct(xs, q):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    k = (len(xs) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return xs[lo] + (xs[hi] - xs[lo]) * (k - lo)
