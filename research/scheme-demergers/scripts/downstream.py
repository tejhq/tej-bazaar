"""Rows that change in metrics and unusual (price and volume signals only) between the two rebuilds."""
from datetime import date
from pathlib import Path

import polars as pl

from pipeline.metrics.returns import compute_returns
from pipeline.unusual import compute_unusual

ROOT = Path(__file__).resolve().parents[1]
syms = {x for s in pl.read_csv(ROOT / "changed_symbols.csv")["symbols"] for x in s.split()}


def load(run: str) -> pl.DataFrame:
    df = pl.concat([pl.read_parquet(p) for p in sorted((ROOT / "cache" / run / "adjusted").glob("nse_*.parquet"))], how="diagonal_relaxed")
    return df.filter(pl.col("symbol").is_in(list(syms)))


o, n = load("old"), load("new")
ro, rn = compute_returns(o), compute_returns(n)
num = [c for c in ro.columns if c.startswith("ret")]
j = ro.join(rn, on=["symbol", "isin", "date"], how="inner", suffix="_n", nulls_equal=True)
diff = j.filter(pl.any_horizontal((pl.col(c) - pl.col(f"{c}_n")).abs() > 1e-6 for c in num))
print("returns: rows", j.height, "changed", diff.height, "years", sorted(diff["date"].dt.year().unique()))
rows = []
for y in range(2010, 2027):
    since = date(y, 1, 1)
    a, b = (compute_unusual(d.filter(pl.col("date").dt.year().is_between(y - 1, y)), since=since) for d in (o, n))
    k = ["date", "symbol", "signal"]
    gone, new = a.join(b, on=k, how="anti"), b.join(a, on=k, how="anti")
    val = a.join(b, on=k, suffix="_n").filter((pl.col("value") / pl.col("value_n") - 1).abs() > 1e-6)
    rows.append({"year": y, "removed": gone.height, "added": new.height, "value_changed": val.height})
pl.DataFrame(rows).write_csv(ROOT / "unusual_changes.csv")
for r in rows:
    print(r)
