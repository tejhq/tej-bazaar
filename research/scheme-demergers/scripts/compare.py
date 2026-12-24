"""Compare the old and new rebuilds: who changed, and the return on every listed ex date."""
from pathlib import Path

import polars as pl

from pipeline.actions.curated import load_curated
from pipeline.cli import _chain_for

ROOT = Path(__file__).resolve().parents[1]
OLD, NEW = ROOT / "cache/old", ROOT / "cache/new"
KEY = ["symbol", "series", "date"]

chain = _chain_for((ROOT / "cache/in/nse").resolve())
to_chain = dict(zip(chain["isin"], chain["chain_isin"], strict=True))


def load(run: Path) -> pl.DataFrame:
    return pl.concat([pl.read_parquet(p) for p in sorted((run / "adjusted").glob("nse_*.parquet"))], how="diagonal_relaxed")


o, n = load(OLD), load(NEW)
other = [c for c in o.columns if c not in ("adj_close", "adj_factor_cumulative")]
assert o.select(other).sort(KEY).equals(n.select(other).sort(KEY))
j = o.select(*KEY, "isin", "close", fo="adj_factor_cumulative", ao="adj_close").join(
    n.select(*KEY, fn="adj_factor_cumulative", an="adj_close"), on=KEY, how="inner", nulls_equal=True)
assert j.height == o.height == n.height
j = j.with_columns(
    k=pl.coalesce(pl.col("isin").replace(to_chain), pl.concat_str([pl.lit("sym:"), pl.col("symbol")])),
    pr=pl.col("series").replace_strict({"EQ": 0, "BE": 1, "BZ": 2}, default=3),
)
# Factors that share an ex date multiply in table order, which the added rows shift: last bit only.
bits = j.filter((pl.col("fo") != pl.col("fn")) & ((pl.col("fn") / pl.col("fo") - 1).abs() <= 1e-12))
print("last-bit differences only:", bits.height, "rows,", sorted(set(bits["symbol"])))
changed = j.filter((pl.col("fn") / pl.col("fo") - 1).abs() > 1e-12)
same = j.filter((pl.col("fn") / pl.col("fo") - 1).abs() <= 1e-12)
assert same.filter((pl.col("ao") / pl.col("an") - 1).abs() > 1e-12).is_empty()
assert j.filter(pl.col("fo").is_null() | pl.col("fn").is_null()).is_empty()
print("rows", j.height, "changed rows", changed.height, "instruments changed", changed["k"].n_unique())

s = j.sort("k", "date", "pr").unique(["k", "date"], keep="first", maintain_order=True)
s = s.with_columns(
    pd=pl.col("date").shift(1).over("k"), pc=pl.col("close").shift(1).over("k"),
    step=((pl.col("fn") / pl.col("fo")) / (pl.col("fn") / pl.col("fo")).shift(1).over("k") - 1).abs(),
    old=pl.col("ao") / pl.col("ao").shift(1).over("k") - 1, new=pl.col("an") / pl.col("an").shift(1).over("k") - 1,
)
moved = s.filter(pl.col("step") > 1e-9)

cur = list(load_curated().values())
dem = pl.read_parquet(NEW / "demergers/nse.parquet")
old_dem = pl.read_parquet(OLD / "demergers/nse.parquet")
ev = pl.DataFrame([{"symbol": c.symbol, "ex_date": c.ex_date, "ltype": c.type, "traded": c.traded_symbol, "new_company": c.new_company, "terms": c.terms, "source": c.source} for c in cur])
dm = ev.filter(pl.col("ltype") == "demerger").join(dem, on=["symbol", "ex_date"], how="left")
print("listed demergers", dm.height, "missing from audit", dm.filter(pl.col("status").is_null()).select("symbol", "ex_date").rows())
extra = dem.join(old_dem, on=["symbol", "ex_date"], how="anti").join(ev, on=["symbol", "ex_date"], how="anti")
print("new audit rows not on the list (must be 0):", extra.height)
keep = old_dem.join(dem, on=["symbol", "ex_date"], how="inner", suffix="_n")
print("old demerger decisions kept:", keep.height, "of", old_dem.height, "with a different factor:", keep.filter(pl.col("factor") != pl.col("factor_n")).height)

want = {(r["chain_isin"], r["session_date"]) for r in dm.iter_rows(named=True) if r["status"] == "adjusted"}
splits = [c for c in cur if c.type == "split"]
sk = {c.symbol: s.filter(pl.col("symbol") == c.symbol)["k"][0] for c in splits}
want |= {(sk[c.symbol], s.filter((pl.col("k") == sk[c.symbol]) & (pl.col("date") >= c.ex_date))["date"].min()) for c in splits}
got = {(r["k"], r["date"]) for r in moved.iter_rows(named=True)}
print("return changed on", len(got), "instrument days; expected", len(want))
print("  not expected:", sorted((s.filter((pl.col("k") == k) & (pl.col("date") == d))["symbol"][0], str(d), k) for k, d in got - want))
print("  expected, no change:", sorted((k, str(d)) for k, d in want - got))
keys = {k for k, _ in want}
print("changed instruments outside the list (must be empty):", sorted(set(changed["k"]) - keys))

at = s.select(chain_isin="k", session_date="date", traded_as="symbol", close="close", pc="pc", raw=pl.col("close") / pl.col("pc") - 1, old="old", new="new")
t = dm.join(at, on=["chain_isin", "session_date"], how="left")
rows = t.select("symbol", "traded_as", "ex_date", "ltype", "new_company", "terms", "prev_close", "session_open", "session_close", pl.col("factor").round(4), "method", "status", "reason", pl.col("raw").round(4), pl.col("old").round(4), pl.col("new").round(4), "source")
sp = []
for c in splits:
    r = s.filter((pl.col("k") == sk[c.symbol]) & (pl.col("date") >= c.ex_date)).row(0, named=True)
    sp.append({"symbol": c.symbol, "traded_as": r["symbol"], "ex_date": c.ex_date, "ltype": "split", "new_company": "", "terms": f"{c.face_value_from:g} to {c.face_value_to:g}", "prev_close": r["pc"], "session_open": None, "session_close": r["close"], "factor": c.face_value_to / c.face_value_from, "method": "face_value", "status": "adjusted", "reason": "", "raw": round(r["close"] / r["pc"] - 1, 4), "old": round(r["old"], 4), "new": round(r["new"], 4), "source": c.source})
rows = pl.concat([rows, pl.DataFrame(sp, schema=rows.schema)]).sort("ex_date", "symbol")
rows.write_csv(ROOT / "events.csv")
changed.group_by("k").agg(
    symbols=pl.col("symbol").unique().sort().str.join(" "), rows=pl.len(), first=pl.col("date").min(), last=pl.col("date").max(),
    factor_ratio=(pl.col("fn") / pl.col("fo")).min().round(6),
).sort("symbols").write_csv(ROOT / "changed_symbols.csv")
pl.Config.set_tbl_rows(200)
pl.Config.set_tbl_width_chars(220)
pl.Config.set_tbl_cols(20)
print(rows.select("symbol", "traded_as", "ex_date", "factor", "method", "reason", "raw", "old", "new"))
print(rows.select((pl.col("old") < -0.2).sum().alias("old below -20%"), (pl.col("new") < -0.2).sum().alias("new below -20%"), (pl.col("status") == "adjusted").sum().alias("adjusted")))
