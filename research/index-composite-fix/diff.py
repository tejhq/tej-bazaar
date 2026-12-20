"""Diff two indices/ trees: events per index and membership spans. usage: diff.py <old root> <new root>"""
import sys
from pathlib import Path

import polars as pl

pl.Config.set_tbl_rows(60)
pl.Config.set_tbl_width_chars(200)
pl.Config.set_fmt_str_lengths(40)
a, b = Path(sys.argv[1]), Path(sys.argv[2])
for f, key in (("events", ["effective", "index", "action", "isin_key", "symbol", "name", "source"]),
               ("membership", ["index", "isin", "isin_key", "symbol", "valid_from", "valid_to", "source"]),
               ("validation", ["index", "snapshot_date", "matched", "expected", "note"])):
    x, y = pl.read_parquet(a / f"indices/{f}.parquet"), pl.read_parquet(b / f"indices/{f}.parquet")
    rem, add = x.join(y, on=key, how="anti", nulls_equal=True), y.join(x, on=key, how="anti", nulls_equal=True)
    print(f"== {f}: {x.height} -> {y.height} rows, {rem.height} removed, {add.height} added")
    if rem.height or add.height:
        s = pl.concat([rem.with_columns(pl.lit("-").alias("d")), add.with_columns(pl.lit("+").alias("d"))])
        print(s.group_by("index", "d").len().sort("index", "d"))
        print(s.sort("index", *[c for c in key if c != "index"][:2]))
