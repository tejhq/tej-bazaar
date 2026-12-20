import glob
import os

import polars as pl

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
C = HERE + "/cache"
OUT = HERE

dem = pl.read_parquet(C + "/run_new_dem/nse.parquet")
rows = []
changed_isins: set = set()
max_ratio = 0.0
for f in sorted(glob.glob(C + "/run_old/nse_*.parquet")):
    y = os.path.basename(f)
    o = pl.read_parquet(f).with_row_index("_r")
    n = pl.read_parquet(C + "/run_new/" + y).with_row_index("_r")
    assert o.height == n.height
    key = ["symbol", "series", "date"]
    j = o.select(*key, "isin", ao="adj_close", fo="adj_factor_cumulative").join(
        n.select(*key, an="adj_close", fn="adj_factor_cumulative"), on=key, how="inner", nulls_equal=True)
    assert j.height == o.height, y
    ch = j.filter((pl.col("ao") != pl.col("an")) | (pl.col("ao").is_null() != pl.col("an").is_null()))
    changed_isins |= set(ch["isin"].drop_nulls().to_list())
    if ch.height:
        max_ratio = max(max_ratio, float((ch["fn"] / ch["fo"]).min() ** -1), float((ch["fn"] / ch["fo"]).max()))
    rows.append({"file": y, "rows": o.height, "rows_changed": ch.height, "symbols_changed": ch["symbol"].n_unique()})
    other = [c for c in o.columns if c not in ("adj_close", "adj_factor_cumulative", "_r")]
    assert o.select(other).sort(key).equals(n.select(other).sort(key)), y

per_year = pl.DataFrame(rows)
per_year.write_csv(OUT + "/per_year_changes.csv")
print(per_year)

# Byte identity of every instrument without an applied demerger
adj_isins = set(dem.filter(pl.col("status") == "adjusted")["isin"].to_list())
o_all = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(C + "/run_old/nse_*.parquet"))])
n_all = pl.concat([pl.read_parquet(C + "/run_new/" + os.path.basename(f)) for f in sorted(glob.glob(C + "/run_old/nse_*.parquet"))])
print("isins changed:", len(changed_isins), "isins with applied demerger:", len(adj_isins))
from pathlib import Path  # noqa: E402

from pipeline.cli import _chain_for  # noqa: E402

chain = _chain_for(Path(C + "/nse"))
to_chain = dict(zip(chain["isin"].to_list(), chain["chain_isin"].to_list()))
adj_chains = set(dem.filter(pl.col("status") == "adjusted")["chain_isin"].to_list())
outside = sorted(i for i in changed_isins if to_chain.get(i, i) not in adj_chains)
print("changed ISINs whose chain has no applied demerger (must be empty):", outside)
assert not outside
print("max cumulative factor ratio new/old:", round(max_ratio, 3))

# ex-date move, old vs new, per event, on the symbol the parent traded under that session
pr = pl.col("series").replace_strict({"EQ": 0, "BE": 1, "BZ": 2}, default=3)
n_all = n_all.with_columns(_pr=pr).sort("symbol", "date", "_pr").unique(["symbol", "date"], keep="first", maintain_order=True)
o_all = o_all.with_columns(_pr=pr).sort("symbol", "date", "_pr").unique(["symbol", "date"], keep="first", maintain_order=True)
p = n_all.select("isin", "symbol", "date", "close", an="adj_close").join(
    o_all.select("symbol", "date", ao="adj_close"), on=["symbol", "date"], how="left").sort("symbol", "date")
p = p.with_columns(
    pc=pl.col("close").shift(1).over("symbol"),
    pan=pl.col("an").shift(1).over("symbol"),
    pao=pl.col("ao").shift(1).over("symbol"),
).unique(["isin", "date"], keep="first")
ev = dem.join(p.rename({"date": "session_date"}).drop("symbol"), on=["isin", "session_date"], how="left").with_columns(
    raw_move=(pl.col("close") / pl.col("pc") - 1),
    old_adj_move=(pl.col("ao") / pl.col("pao") - 1),
    new_adj_move=(pl.col("an") / pl.col("pan") - 1),
)
table = ev.select(
    "symbol", "ex_date", "status", "reason", "method", "prev_close", "session_open", "value",
    pl.col("factor").round(4), pl.col("raw_move").round(4), pl.col("old_adj_move").round(4), pl.col("new_adj_move").round(4),
).sort("ex_date")
table.write_csv(OUT + "/demerger_events.csv")
pl.Config.set_tbl_rows(200)
pl.Config.set_tbl_width_chars(250)
print(table.select(
    pl.col("raw_move").median().alias("raw_med"),
    pl.col("new_adj_move").median().alias("new_med"),
    (pl.col("new_adj_move") < -0.2).sum().alias("new<-20%"),
    (pl.col("old_adj_move") < -0.2).sum().alias("old<-20%"),
))
print(table.group_by("status", "reason").len())
summary = pl.DataFrame({
    "metric": ["rows_total", "rows_changed", "isins_changed", "isins_with_applied_demerger", "max_cum_factor_ratio"],
    "value": [float(per_year["rows"].sum()), float(per_year["rows_changed"].sum()), float(len(changed_isins)), float(len(adj_isins)), round(max_ratio, 3)],
})
summary.write_csv(OUT + "/summary_counts.csv")
print(summary)
