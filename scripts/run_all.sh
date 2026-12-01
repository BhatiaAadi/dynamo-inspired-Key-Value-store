#!/usr/bin/env bash
# Run every experiment, then draw the plots. Results land in results/.
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-.venv/bin/python}"
export PYTHONPATH=.
"$PY" experiments/e1_concurrent.py --trials 30
"$PY" experiments/e2_partition.py --trials 5 --ops 10
"$PY" experiments/e3_quorum_sweep.py --duration 8 --readers 4
"$PY" experiments/plot.py
