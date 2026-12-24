#!/usr/bin/env bash
# Runs the daily job's action steps on local copies. Usage: rebuild.sh <code dir> <name> [python]
# Needs cache/in with nse/ (raw prices) and actions/ (published action files).
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
code=$1; run=$root/cache/$2; py=${3:-python}
in=$(readlink -f "$root/cache/in")
rm -rf "$run"; mkdir -p "$run/actions"
cp "$in"/actions/nse_*.parquet "$run/actions/"
cd "$code"; export PYTHONPATH=$code
tb() { "$py" -m pipeline.cli actions "$@"; }
tb reparse --actions-dir "$run/actions"
tb adjust --all-years -e nse --prices-dir "$in" --actions-dir "$run/actions" --out-dir "$run/adjusted"
tb derive --write -e nse --adjusted-dir "$run/adjusted" --actions-dir "$run/actions"
tb fill-isin -e nse --prices-dir "$in" --actions-dir "$run/actions"
tb adjust --all-years -e nse --prices-dir "$in" --actions-dir "$run/actions" --out-dir "$run/adjusted" --demerger-dir "$run/demergers"
tb reparse --actions-dir "$run/actions" | tail -25
