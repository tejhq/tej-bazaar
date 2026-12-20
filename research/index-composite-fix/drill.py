"""Members entering or leaving at the edges of an off-size span: drill.py <root> <index> <from> <to>"""
import sys
from datetime import date, timedelta
from pathlib import Path

import polars as pl

root, idx, a, b = Path(sys.argv[1]), sys.argv[2], date.fromisoformat(sys.argv[3]), date.fromisoformat(sys.argv[4])
m = pl.read_parquet(root / "indices/membership.parquet").filter(pl.col("index") == idx).with_columns(pl.col("valid_to").fill_null(date(9999, 1, 1)))
def at(d):
    x = m.filter((pl.col("valid_from") <= d) & (pl.col("valid_to") >= d))
    return dict(zip(x["isin_key"], x["symbol"], strict=True))
pre, mid, post = at(a - timedelta(days=1)), at(a), at(b + timedelta(days=1))
print(idx, a, b, len(pre), len(mid), len(post))
print(" entered at start:", sorted(mid[k] for k in set(mid) - set(pre)), " left at start:", sorted(pre[k] for k in set(pre) - set(mid)))
print(" entered after end:", sorted(post[k] for k in set(post) - set(mid)), " left after end:", sorted(mid[k] for k in set(mid) - set(post)))
