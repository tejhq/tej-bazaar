"""List scheme rows and unexplained one-day falls, with the factor the demerger rule would give."""
import sys
from pathlib import Path

import polars as pl

from pipeline.actions.back_adjust import demerger_audit, resolve_isin_via_symbol_history
from pipeline.cli import _action_isins, _chain_for, _isin_anchors_for
from pipeline.instrument import remap_isin
from pipeline.isin_backfill import apply_isin_anchors

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "cache/in"
FALL = float(sys.argv[1]) if len(sys.argv) > 1 else 0.20

px = pl.concat([pl.read_parquet(p, columns=["symbol", "series", "isin", "date", "open", "close", "volume"], hive_partitioning=False) for p in sorted((SRC / "nse").rglob("*.parquet"))], how="vertical_relaxed")
anchors = _isin_anchors_for(SRC / "nse", _action_isins(SRC / "actions", "NSE"))
px = apply_isin_anchors(px, anchors)
chain = _chain_for(SRC / "nse", anchors)


def keyed(df):
    return remap_isin(df, chain).with_columns(isin=pl.coalesce("isin", pl.concat_str([pl.lit("sym:"), pl.col("symbol")]))).drop("_isin_raw")


acts = pl.concat([pl.read_parquet(p) for p in sorted((SRC / "actions").glob("nse_*.parquet"))])
acts = keyed(resolve_isin_via_symbol_history(acts, px)).with_columns(_s=pl.col("raw_subject").str.to_lowercase())
kpx = keyed(px)
one = kpx.unique(["isin", "date"], keep="first", maintain_order=True).sort("isin", "date")
one = one.with_columns(
    pd=pl.col("date").shift(1).over("isin"), pc=pl.col("close").shift(1).over("isin"), psym=pl.col("symbol").shift(1).over("isin"),
).with_columns(move=pl.col("close") / pl.col("pc") - 1, omove=pl.col("open") / pl.col("pc") - 1)
adj = pl.concat([pl.read_parquet(p, columns=["symbol", "series", "date", "adj_close"]) for p in sorted((SRC / "run_new").glob("nse_*.parquet"))])
one = one.join(adj, on=["symbol", "series", "date"], how="left").sort("isin", "date").with_columns(
    adjmove=pl.col("adj_close") / pl.col("adj_close").shift(1).over("isin") - 1)

scheme = acts.filter(pl.col("type").is_in(["other", "merger"]) & pl.col("_s").str.contains("scheme|sheme|merg|amalg|capital reduc|arrang|cash-out")).select("isin", "ex_date", nse_symbol="symbol", type="type", subject="raw_subject").unique(["isin", "ex_date"])
falls = one.filter((pl.col("adjmove") < -FALL) & ((pl.col("date") - pl.col("pd")).dt.total_days() <= 10) & ~pl.col("symbol").str.contains(r"-RE\d?$|-E\d$"))
falls = falls.join(scheme.select("isin", date="ex_date"), on=["isin", "date"], how="anti")
near = falls.select("isin", "date").join(acts.select("isin", "ex_date", "type", "raw_subject"), on="isin").filter((pl.col("ex_date") - pl.col("date")).dt.total_days().abs() <= 5)
near = near.group_by("isin", "date").agg(near=pl.concat_str("ex_date", pl.lit(" "), "type", pl.lit(": "), "raw_subject").str.join(" | "))
falls = falls.join(near, on=["isin", "date"], how="left")

ev = pl.concat([scheme.select("isin", "ex_date", symbol="nse_symbol"), falls.select("isin", ex_date="date", symbol="symbol")])
aud = demerger_audit(ev.select("isin", "symbol", "ex_date"), kpx)
sess = one.select("isin", session_date="date", traded="symbol", series="series", move="move", adjmove="adjmove")
out = (
    aud.join(sess, on=["isin", "session_date"], how="left")
    .join(scheme.select("isin", "ex_date", "type", "subject"), on=["isin", "ex_date"], how="left")
    .join(falls.select("isin", "near", ex_date="date"), on=["isin", "ex_date"], how="left")
    .with_columns(rule_move=(pl.col("session_close") / (pl.col("prev_close") * pl.col("factor")) - 1))
    .select("symbol", "traded", "series", "ex_date", "type", "subject", "near", "prev_date", "prev_close", "session_date", "session_open", "session_close", pl.col("move").round(4), pl.col("adjmove").round(4), pl.col("factor").round(4), "status", "reason", pl.col("rule_move").round(4), chain="isin")
    .sort("ex_date", "symbol")
)
out.write_csv(ROOT / "cache/candidates.csv")
pl.Config.set_tbl_rows(1000)
pl.Config.set_tbl_cols(30)
pl.Config.set_tbl_width_chars(260)
pl.Config.set_fmt_str_lengths(60)
c = ["symbol", "traded", "ex_date", "prev_date", "prev_close", "session_date", "session_open", "session_close", "move", "adjmove", "factor", "reason", "rule_move"]
with pl.Config(tbl_formatting="ASCII_MARKDOWN", tbl_hide_column_data_types=True, tbl_hide_dataframe_shape=True):
    print(out.filter(pl.col("subject").is_not_null()).select(c))
    print(out.filter(pl.col("subject").is_null()).select("symbol", "series", "ex_date", "prev_date", "prev_close", "session_open", "session_close", "adjmove", "factor", "reason", "near"))
