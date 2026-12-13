"""Debug helper: members of an index on a date, flagging ones not trading then."""
import sys
from datetime import date, timedelta

import polars as pl

m = pl.read_parquet(sys.argv[1])
h = pl.read_parquet(sys.argv[2])
idx, d = sys.argv[3], date.fromisoformat(sys.argv[4])
x = m.filter((pl.col("index") == idx) & (pl.col("valid_from") <= d) & (pl.col("valid_to").is_null() | (pl.col("valid_to") >= d)))
print(len(x))
h = h.with_columns(pl.col("isin").str.slice(0, 9).alias("k"))
for r in x.sort("symbol").iter_rows(named=True):
    t = h.filter((pl.col("k") == r["isin_key"]) & (pl.col("valid_from") <= d + timedelta(days=5)) & (pl.col("valid_to") >= d - timedelta(days=5)))
    flag = "" if t.height else "  NOT TRADING"
    if len(sys.argv) > 5 or flag:
        print(r["symbol"], r["isin"], r["valid_from"], r["valid_to"], r["source"], flag)
