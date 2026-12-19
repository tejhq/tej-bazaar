"""Backfill ISINs across the legacy bhavcopy cutover.

NSE bhavcopies before 2012-01-02 carry no ISIN. Every derived step keys on
ISIN, so without this the adjust step applies no corporate actions to 2010
and 2011 and the metrics step lumps every ISIN-less row into one series.

Rule: a symbol inherits its first observed ISIN backwards only if it traded
on both the last ISIN-less day and the first ISIN day. That continuity is
strong evidence it is the same instrument; a ticker that vanished before the
cutover and was reused later is not touched. Rows that stay null are keyed
by symbol downstream (``series_key``) so they never share a window.

The raw bhavcopy parquet is never rewritten; this applies to derived
outputs only, and the README documents the null ISINs in the raw data.
"""
from __future__ import annotations

import polars as pl

# A symbol's last ISIN-less session and its first session with an ISIN this close together are one
# instrument. Some 2011 files already carry ISINs for part of the market, before the cutover.
MAX_GAP_DAYS = 7

# An exchange action carrying an ISIN names the instrument behind a symbol on its ex date. It
# vouches for the symbol's ISIN-less bars only when it falls inside the run or this soon after it.
ACTION_WINDOW_DAYS = 180


def isin_anchors(prices: pl.DataFrame, actions: pl.DataFrame | None = None) -> pl.DataFrame:
    """Return ``(symbol, isin)`` for symbols continuous across the cutover.

    ``prices`` needs ``date``, ``symbol``, ``isin`` and should span both sides
    of the cutover (at least the two years around it). Empty result when
    there is no cutover in the data. ``actions`` (``symbol``, ``isin``,
    ``ex_date``) adds symbols that stopped trading before the cutover.
    """
    cutover = _cutover_anchors(prices)
    if actions is None or actions.is_empty():
        return cutover
    extra = action_anchors(prices, actions)
    return pl.concat([cutover, extra.join(cutover, on="symbol", how="anti")]).sort("symbol")


def action_anchors(prices: pl.DataFrame, actions: pl.DataFrame) -> pl.DataFrame:
    """``(symbol, isin)`` for symbols whose ISIN-less bars one action vouches for.

    The symbol's ISIN-less run is its null-ISIN bars. Every action with an ISIN and an ex date from
    the run's first day to ``ACTION_WINDOW_DAYS`` after its last must agree on one ISIN. Symbols
    with no such action, or two different ISINs, stay unanchored.
    """
    empty = pl.DataFrame(schema={"symbol": pl.Utf8, "isin": pl.Utf8})
    if prices.is_empty() or actions.is_empty() or "isin" not in prices.columns:
        return empty
    runs = (
        prices.filter(pl.col("isin").is_null() | (pl.col("isin") == ""))
        .group_by("symbol")
        .agg(pl.col("date").min().alias("_first"), pl.col("date").max().alias("_last"))
    )
    named = actions.filter(pl.col("isin").is_not_null() & (pl.col("isin") != "")).select(
        "symbol", "isin", "ex_date"
    )
    return (
        named.join(runs, on="symbol", how="inner")
        .filter(
            (pl.col("ex_date") >= pl.col("_first"))
            & (pl.col("ex_date") <= pl.col("_last") + pl.duration(days=ACTION_WINDOW_DAYS))
        )
        .group_by("symbol")
        .agg(pl.col("isin").unique().alias("_isins"))
        .filter(pl.col("_isins").list.len() == 1)
        .select("symbol", pl.col("_isins").list.first().alias("isin"))
        .sort("symbol")
    )


def _cutover_anchors(prices: pl.DataFrame) -> pl.DataFrame:
    if prices.is_empty() or "isin" not in prices.columns:
        return pl.DataFrame(schema={"symbol": pl.Utf8, "isin": pl.Utf8})
    has = prices.filter(pl.col("isin").is_not_null() & (pl.col("isin") != ""))
    missing = prices.filter(pl.col("isin").is_null() | (pl.col("isin") == ""))
    if has.is_empty() or missing.is_empty():
        return pl.DataFrame(schema={"symbol": pl.Utf8, "isin": pl.Utf8})
    early = _early_anchors(has, missing)
    first_isin_day = has["date"].min()
    last_null_day = missing.filter(pl.col("date") < first_isin_day)["date"].max()
    if last_null_day is None:
        return early.sort("symbol")
    after = (
        has.filter(pl.col("date") == first_isin_day)
        .sort(["symbol", "isin"])
        .unique(subset=["symbol"], keep="first")
        .select("symbol", "isin")
    )
    before = missing.filter(pl.col("date") == last_null_day).select("symbol").unique()
    cutover = after.join(before, on="symbol", how="inner")
    return pl.concat([cutover, early.join(cutover, on="symbol", how="anti")]).sort("symbol")


def _early_anchors(has: pl.DataFrame, missing: pl.DataFrame) -> pl.DataFrame:
    """Symbols whose ISIN-less run ends within ``MAX_GAP_DAYS`` of their first ISIN session."""
    last_null = missing.group_by("symbol").agg(pl.col("date").max().alias("_last_null"))
    first = (
        has.sort(["symbol", "date", "isin"])
        .group_by("symbol", maintain_order=True)
        .agg(pl.col("date").first().alias("_first"), pl.col("isin").first())
    )
    gap = (pl.col("_first") - pl.col("_last_null")).dt.total_days()
    return (
        first.join(last_null, on="symbol", how="inner")
        .filter((gap > 0) & (gap <= MAX_GAP_DAYS))
        .select("symbol", "isin")
    )


def apply_isin_anchors(prices: pl.DataFrame, anchors: pl.DataFrame) -> pl.DataFrame:
    """Fill null or empty ISINs from ``anchors`` by symbol. Other rows unchanged."""
    if anchors.is_empty() or "isin" not in prices.columns:
        return prices
    return (
        prices.join(anchors.rename({"isin": "_isin_fill"}), on="symbol", how="left")
        .with_columns(
            pl.when(pl.col("isin").is_null() | (pl.col("isin") == ""))
            .then(pl.col("_isin_fill"))
            .otherwise(pl.col("isin"))
            .alias("isin")
        )
        .drop("_isin_fill")
    )


def series_key() -> pl.Expr:
    """Partition key for per-instrument windows: ISIN, else the symbol.

    Null ISINs would otherwise collapse into a single polars group.
    """
    return (
        pl.when(pl.col("isin").is_null() | (pl.col("isin") == ""))
        .then(pl.concat_str([pl.lit("sym:"), pl.col("symbol")]))
        .otherwise(pl.col("isin"))
    )
