"""Compare two results builds and print newly flagged rows beside their neighbours, for review by hand.

python research/quarterly-results/check_scale.py OLD_BUILD NEW_BUILD [sample] [seed]
"""

import sys
from pathlib import Path

import polars as pl

from pipeline.results import scale, store

old, new = (pl.read_parquet(store.out_path(Path(p))) for p in sys.argv[1:3])
size, seed = (int(a) for a in [*sys.argv[3:], *("60", "77")[len(sys.argv) - 3 :]])
assert old.select(store.ROW_ID).equals(new.select(store.ROW_ID)), "rows or order differ"
print(f"{new.height} rows, same keys in the same order")
for c in new.columns:
    n = (~old[c].eq_missing(new[c])).sum()
    if n:
        print(f"  {c}: {n} rows changed")


def has(df: pl.DataFrame, flag: str) -> pl.Series:
    return df["flags"].fill_null("").str.contains(flag)


df = new.with_row_index("_i").join(scale.explain(new), on="_i").sort("_i").with_columns(_new=has(new, scale.SCALE) & ~has(old, scale.SCALE))
hits = df.filter("_new")
print(f"{scale.SCALE}: {hits.height} new rows, {hits['filing_id'].n_unique()} filings, {hits['symbol'].n_unique()} companies")
print({r: hits.filter(r).height for r in scale.RULES}, "(rules overlap)")
print(f"{store.RATIO_SMALL}: {has(new, store.RATIO_SMALL).sum()} rows")


def short(r: dict) -> str:
    return " ".join(f"{r[c]:.2g}" if r[c] is not None else "-" for c in ("total_income", "profit_after_tax", "paid_up_equity_capital", "basic_eps"))


picks = hits.unique("filing_id", maintain_order=True)
for r in picks.sample(min(size, picks.height), seed=seed).sort("symbol").iter_rows(named=True):
    near = df.filter(symbol=r["symbol"], nature=r["nature"], period_months=3).filter(pl.col("filing_id") != r["filing_id"]).sort("period_end")
    side = [near.filter(pl.col("period_end") <= r["period_end"]).tail(2), near.filter(pl.col("period_end") > r["period_end"]).head(2)]
    rules = "/".join(k for k in scale.RULES if r[k])
    print(f"{r['symbol']} {r['nature'][0]} {r['period_end']} {r['period_months']}m [{rules}] {short(r)} <<", " | ".join(short(t) for s in side for t in s.iter_rows(named=True)))
