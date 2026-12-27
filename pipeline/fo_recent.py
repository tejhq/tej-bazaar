"""The last few trading days of NSE F&O with Greeks in one small file.

tej-api keeps it on local disk to answer option chains for recent days without going to R2.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

RECENT_DAYS = 5
GREEKS = ["iv", "delta", "gamma", "theta", "vega"]
_KEY = ["symbol", "date", "expiry", "strike", "option_type"]


def is_current(year: int, today: date) -> bool:
    """Whether `year` holds the newest sessions, so re-running an old year leaves the file alone."""
    return year >= (today - timedelta(days=3)).year


def fo_recent(rows: pl.LazyFrame, greeks: pl.DataFrame, days: int = RECENT_DAYS) -> pl.DataFrame:
    """Every contract of the last `days` sessions in `rows`, futures included, sorted by symbol."""
    dates = rows.select(pl.col("date").unique().sort().tail(days)).collect()["date"].to_list()
    recent = rows.filter(pl.col("date").is_in(dates)).collect()
    return recent.join(greeks.select(*_KEY, *GREEKS), on=_KEY, how="left").sort([*_KEY, "instrument"])
