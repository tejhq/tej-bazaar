"""Debug helper: per-index validation totals and consistency counts from a build."""
import re
import sys
from pathlib import Path

import polars as pl

out, report = Path(sys.argv[1]), Path(sys.argv[2])
v = pl.read_parquet(out / "indices" / "validation.parquet")
m = pl.read_parquet(out / "indices" / "membership.parquet")
cons = {}
for line in report.read_text().splitlines():
    x = re.match(r"^(NIFTY [A-Z0-9 ]+): (\d+) events, (\d+) unresolved, (\d+) violations, (\d+) off-size segments, (\d+) not trading", line)
    if x:
        cons[x[1]] = x.groups()[1:]
print("index|start|captures|matched/expected|rate|events|unres|viol|offsize|nottrading")
for idx in sorted(set(m["index"])):
    x = v.filter(pl.col("index") == idx)
    a, b = int(x["matched"].sum()), int(x["expected"].sum())
    st = m.filter(pl.col("index") == idx)["valid_from"].min()
    c = cons.get(idx, ("-",) * 5)
    print(f"{idx}|{st}|{x.height}|{a}/{b}|{100 * a / max(b, 1):.1f}%|" + "|".join(c))
