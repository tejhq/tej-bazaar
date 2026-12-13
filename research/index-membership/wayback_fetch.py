"""One-off: fetch Wayback validation captures for the broad indices into the raw cache."""
import sys
from datetime import date
from pathlib import Path

from pipeline.indices.fetch import PoliteFetcher
from pipeline.indices.wayback import FILES, cdx_rows, fetch_captures, pick

raw = Path(sys.argv[1])
limit = int(sys.argv[2]) if len(sys.argv) > 2 else 25
f = PoliteFetcher(log_path=raw.parent / "fetch.log", wayback_gap=30.0)
rows = cdx_rows(f, raw)
print("cdx rows", len(rows), flush=True)
picks = {}
for idx in FILES:
    allc = pick(rows, idx, date(2009, 6, 1), 10_000)
    picks[idx] = pick(rows, idx, date(2009, 6, 1), limit)
    print(idx, "distinct", len(allc), "picked", len(picks[idx]), flush=True)
if "--list" in sys.argv:
    sys.exit()
order = {"NIFTY 200": 6, "NIFTY 500": 8, "NIFTY BANK": limit, "NIFTY 200 ": limit, "NIFTY 500 ": limit, "NIFTY NEXT 50": limit, "NIFTY 100": 6}
picks = {k: pick(rows, k.strip(), date(2009, 6, 1), n) for k, n in order.items()}
got = fetch_captures(f, raw, picks)
for k, v in got.items():
    print(k, len(v), flush=True)
