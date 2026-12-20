"""Scan indices/ outputs for composite-move errors, size deviations and containment breaks.

usage: scan.py <dir holding indices/> [end YYYY-MM-DD]
"""

import sys
from datetime import date, timedelta
from pathlib import Path

import polars as pl

root = Path(sys.argv[1])
end = date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else date(2026, 12, 19)
SIZE = {"NIFTY 50": 50, "NIFTY NEXT 50": 50, "NIFTY 100": 100, "NIFTY 200": 200, "NIFTY 500": 500,
        "NIFTY MIDCAP 150": 150, "NIFTY SMALLCAP 250": 250}
PARENT = {"NIFTY 50": ["NIFTY 100", "NIFTY 200", "NIFTY 500"], "NIFTY NEXT 50": ["NIFTY 100", "NIFTY 200", "NIFTY 500"],
          "NIFTY 100": ["NIFTY 200", "NIFTY 500"], "NIFTY 200": ["NIFTY 500"],
          "NIFTY MIDCAP 150": ["NIFTY 500"], "NIFTY SMALLCAP 250": ["NIFTY 500"]}
SUBS = {c: [s for s, ps in PARENT.items() if c in ps] for c in SIZE}

ev = pl.read_parquet(root / "indices/events.parquet")
m = pl.read_parquet(root / "indices/membership.parquet").with_columns(pl.col("valid_to").fill_null(end))

print("== events: composite out on the same date as an in to a contained sub-index (and not out of that sub-index's other parent)")
ins = ev.filter(pl.col("action") == "in").select("effective", "isin_key", pl.col("index").alias("sub"))
bad_ev = []
for c, subs in SUBS.items():
    if not subs:
        continue
    o = ev.filter((pl.col("index") == c) & (pl.col("action") == "out"))
    j = o.join(ins.filter(pl.col("sub").is_in(subs)), on=["effective", "isin_key"])
    bad_ev.append(j)
bad_ev = pl.concat(bad_ev) if bad_ev else pl.DataFrame()
print(bad_ev.select("index", "symbol", "action", "effective", "sub", "source").sort("effective") if bad_ev.height else "none")
print(bad_ev.group_by("index").len() if bad_ev.height else "")




def daily_counts(idx):
    x = m.filter(pl.col("index") == idx)
    lo = x["valid_from"].min()
    d = pl.date_range(lo, end, "1d", eager=True).alias("d").to_frame()
    return d.join_where(x, pl.col("d") >= pl.col("valid_from"), pl.col("d") <= pl.col("valid_to")).group_by("d").agg(pl.col("isin_key").n_unique().alias("n")).join(d, on="d", how="right").with_columns(pl.col("n").fill_null(0)).sort("d")

print("== size deviation (calendar days)")
rows = []
for idx, n in SIZE.items():
    dc = daily_counts(idx)
    off = dc.filter(pl.col("n") != n)
    dev = int((off["n"] - n).abs().sum()) if off.height else 0
    spans = []
    if off.height:
        cur = None
        for d, k in off.select("d", "n").iter_rows():
            if cur and d == cur[1] + timedelta(days=1) and k == cur[2]:
                cur[1] = d
            else:
                if cur:
                    spans.append(cur)
                cur = [d, d, k]
        spans.append(cur)
    rows.append((idx, dc["d"].min(), off.height, dev, [f"{a}..{b}:{k}" for a, b, k in spans][:8], len(spans)))
    print(f"{idx}: from {dc['d'].min()} off-size days {off.height}, member-days off {dev}, spans {len(spans)} {[f'{a}..{b}:{k}' for a, b, k in spans][:8]}")

print("== containment: member-days in a sub-index but not in a parent")
for s, ps in PARENT.items():
    xs = m.filter(pl.col("index") == s).select("isin_key", "symbol", "valid_from", "valid_to")
    for p in ps:
        xp = m.filter(pl.col("index") == p).select("isin_key", pl.col("valid_from").alias("pf"), pl.col("valid_to").alias("pt"))
        start = max(xs["valid_from"].min(), xp["pf"].min())
        tot, ex = 0, {}
        for k, sym, a, b in xs.iter_rows():
            a = max(a, start)
            if a > b:
                continue
            cov = sorted((max(pf, a), min(pt, b)) for pf, pt in xp.filter(pl.col("isin_key") == k).select("pf", "pt").iter_rows() if pf <= b and pt >= a)
            covered = sum((y - x).days + 1 for x, y in cov)
            miss = (b - a).days + 1 - covered
            if miss > 0:
                tot += miss
                ex[sym] = ex.get(sym, 0) + miss
        print(f"{s} not in {p}: {tot} member-days, {len(ex)} stocks {sorted(ex.items(), key=lambda t: -t[1])[:6]}")
