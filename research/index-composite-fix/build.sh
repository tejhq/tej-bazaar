#!/bin/sh
# usage: build.sh <name> [baseline]   rebuilds indices/ into research/index-composite-fix/<name>/ from cached inputs
set -e
H=$(cd "$(dirname "$0")" && pwd)
OUT="$H/$1"
mkdir -p "$OUT/indices" && rm -rf "$OUT/indices/snapshots" && cp -r "$H/cache/data/indices/snapshots" "$OUT/indices/"
ARGS="--offline --data-dir $OUT --raw-dir $H/cache/raw --symbol-history $H/cache/raw/ref/symbol_history_nse.parquet --prices-dir $HOME/.tej/data/archive/hf-2026-11-26/prices_adjusted"
cd "$H/../.."
if [ "$2" = baseline ]; then
  uv run python -c "import sys, pipeline.indices.build as b, pipeline.cli as c; b.composite_extras = lambda *a: []; sys.argv = ['tej-bazaar', 'indices-build'] + sys.argv[1:]; c.app()" $ARGS > "$OUT/build.out" 2>&1
else
  uv run tej-bazaar indices-build $ARGS > "$OUT/build.out" 2>&1
fi
cp "$H/cache/raw/build_report.txt" "$OUT/build_report.txt"
