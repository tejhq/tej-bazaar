"""Point-in-time symbols and ISINs for the corporate actions consumers read.

NSE files an action under the company's latest symbol and often under an ISIN that a split retired
years ago, or a listed bond's. BSE rows carry today's ISIN. Joining them to prices on either column
misses rows, so the published copies name what traded on the last session before the ex date.

Only the published copies change. The `actions/` tree on R2 is the next run's input, and
`curated.csv`, `reparse` and `derive` key on the exchange's own symbol.
"""
from __future__ import annotations

from datetime import date

import polars as pl

from pipeline.instrument import rename_segments

# NSE daily files name no ISIN before this day. Earlier intervals carry one filled back from later
# files, which a split in between makes wrong, so the exchange's own ISIN stays.
NSE_FIRST_ISIN = date(2011, 6, 22)

_SAME_ACTION = [
    "exchange", "symbol", "isin", "ex_date", "type", "raw_subject",
    "ratio_num", "ratio_den", "cash_amount", "face_value_from", "face_value_to",
]


def _instrument(isin: str) -> pl.Expr:
    """An ISIN without its serial, which a split changes. Funds share the rest, so theirs is whole."""
    return pl.when(pl.col(isin).str.starts_with("INF")).then(pl.col(isin)).otherwise(pl.col(isin).str.slice(0, 9))


def _links(history: pl.DataFrame) -> pl.DataFrame:
    """Every pair of symbols the API answers for together."""
    rows = {
        (ex.upper(), symbol, seg.symbol)
        for (ex,), part in history.partition_by("exchange", as_dict=True).items()
        for symbol, segs in rename_segments(part).items()
        for seg in segs
    }
    schema = {"exchange": pl.Utf8, "symbol": pl.Utf8, "_symbol": pl.Utf8}
    return pl.DataFrame(sorted(rows), schema=schema, orient="row").with_columns(_linked=pl.lit(True))


def as_traded(actions: pl.DataFrame, history: pl.DataFrame) -> pl.DataFrame:
    """Put each action on the symbol and ISIN that traded last before its ex date; drop repeats.

    ``history`` is the symbol-history table (``exchange``, ``isin``, ``symbol``, ``valid_from``,
    ``valid_to``). An action finds its instrument by ISIN, else by symbol when the history does not
    know its ISIN. With no earlier trade it stays as filed. So does the symbol when it is a later name that
    `rename_segments` does not link to the older one (a new ISIN after a long suspension): the API
    follows those links, and asking for the current symbol would miss the row.
    """
    if actions.is_empty():
        return actions
    acts = actions.with_row_index("_row").with_columns(_key=_instrument("isin"))
    hist = history.select(
        pl.col("exchange").str.to_uppercase(), pl.col("isin").alias("_isin"), pl.col("symbol").alias("_symbol"),
        "valid_from", "valid_to",
    ).with_columns(_key=_instrument("_isin"))
    known = hist.select("exchange", "_key").unique()
    cols = ["_row", "isin", "symbol", "ex_date", "_isin", "_symbol", "valid_from", "valid_to"]
    by_isin = acts.join(hist, on=["exchange", "_key"]).select(cols)
    by_symbol = (
        acts.join(known, on=["exchange", "_key"], how="anti")
        .join(hist, left_on=["exchange", "symbol"], right_on=["exchange", "_symbol"])
        .with_columns(_symbol=pl.col("symbol"))
        .select(cols)
    )
    found = (
        pl.concat([by_isin, by_symbol])
        .filter(pl.col("valid_from") < pl.col("ex_date"))
        .with_columns(
            _last=pl.min_horizontal("valid_to", pl.col("ex_date") - pl.duration(days=1)),
            _same_isin=(pl.col("_isin") == pl.col("isin")).fill_null(False),
            _same_symbol=pl.col("_symbol") == pl.col("symbol"),
        )
        # Two share classes can trade side by side: the one filed wins.
        .sort(["_row", "_last", "_same_isin", "_same_symbol", "valid_from", "_isin"],
              descending=[False, True, True, True, True, False])
        .unique("_row", keep="first", maintain_order=True)
        .select("_row", "_isin", "_symbol")
    )
    # Filed under a name that took over later, or that never traded here.
    later = pl.concat([
        by_isin.filter((pl.col("_symbol") == pl.col("symbol")) & (pl.col("valid_from") >= pl.col("ex_date"))).select("_row"),
        acts.join(hist, left_on=["exchange", "symbol"], right_on=["exchange", "_symbol"], how="anti").select("_row"),
    ]).unique().with_columns(_later=pl.lit(True))
    unlinked = pl.col("_later").fill_null(False) & pl.col("_linked").is_null()
    filed_isin = (pl.col("exchange") == "NSE") & (pl.col("ex_date") <= NSE_FIRST_ISIN) & pl.col("isin").is_not_null()
    return (
        acts.join(found, on="_row", how="left")
        .join(later, on="_row", how="left")
        .join(_links(history), on=["exchange", "symbol", "_symbol"], how="left")
        .with_columns(
            symbol=pl.when(unlinked).then("symbol").otherwise(pl.coalesce("_symbol", "symbol")),
            isin=pl.when(filed_isin).then("isin").otherwise(pl.coalesce("_isin", "isin")),
        )
        # The same action filed twice: under two names, or again once its record date was known.
        .sort(["record_date", "_row"], nulls_last=True)
        .unique(_SAME_ACTION, keep="first", maintain_order=True)
        .sort("_row")
        .select(actions.columns)
    )
