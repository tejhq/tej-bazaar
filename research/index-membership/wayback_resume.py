"""One-off: resume Wayback validation captures for chosen indices, with a time budget.

Uses only cached CDX listings. Stops after `minutes` or after 3 failures in a row.
"""
import sys
import time
from datetime import date
from pathlib import Path

from pipeline.indices.fetch import PoliteFetcher
from pipeline.indices.wayback import cdx_rows, fetch_captures, pick

raw = Path(sys.argv[1])
minutes = float(sys.argv[2])
indices = sys.argv[3].split(",")
f = PoliteFetcher(log_path=raw.parent / "fetch.log", wayback_gap=27.0, wayback_backoff=300.0, retries=2)
rows = cdx_rows(f, raw)
deadline = time.monotonic() + minutes * 60
fails = 0
for idx in indices:
    for cap in pick(rows, idx, date(2009, 7, 1), 25):
        if time.monotonic() > deadline:
            print("time budget used, stopping", flush=True)
            sys.exit(0)
        msgs = []
        got = fetch_captures(f, raw, {idx: [cap]}, log=msgs.append)
        for m in msgs:
            print(m, flush=True)
        if got:
            fails = 0
            print(idx, cap[0], "ok", flush=True)
        elif any("HTTP" in m or "Error" in m or "ERR" in m for m in msgs):
            fails += 1
            if fails >= 3:
                print("3 failures in a row, stopping", flush=True)
                sys.exit(1)
print("done", flush=True)
