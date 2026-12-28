"""NSE F&O contracts with their Greeks in files tej-api can fetch whole.

`fo_recent/nse.parquet` holds the last few sessions, kept on tej-api's local disk.
`fo_months/nse/YYYY-MM/SYMBOL.parquet` holds one symbol's month, mostly under 100 KB. A chain
from the yearly files takes tens of round trips to R2, one per column; a month file takes one.
`fo_futures/nse_YYYY.parquet` holds every symbol's futures for a year, about 3 MB.
"""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl

RECENT_DAYS = 5
GREEKS = ["iv", "delta", "gamma", "theta", "vega"]
_KEY = ["symbol", "date", "expiry", "strike", "option_type"]
BATCH_ROWS = 1_000_000


def is_current(year: int, today: date) -> bool:
    """Whether `year` holds the newest sessions, so re-running an old year leaves the file alone."""
    return year >= (today - timedelta(days=3)).year


def fo_recent(rows: pl.LazyFrame, greeks: pl.DataFrame, days: int = RECENT_DAYS) -> pl.DataFrame:
    """Every contract of the last `days` sessions in `rows`, futures included, sorted by symbol."""
    dates = rows.select(pl.col("date").unique().sort().tail(days)).collect()["date"].to_list()
    return with_greeks(rows.filter(pl.col("date").is_in(dates)), greeks.lazy()).collect()


def with_greeks(rows: pl.LazyFrame, greeks: pl.LazyFrame) -> pl.LazyFrame:
    """Every contract in `rows`, futures included, with its Greeks, sorted by symbol then date."""
    out = rows.join(greeks.select(*_KEY, *GREEKS), on=_KEY, how="left", validate="m:1")
    return out.sort([*_KEY, "instrument"])


def write_fo_futures(rows: pl.LazyFrame, path: Path) -> int:
    """Write the futures in `rows` to one file sorted by symbol then date; returns the row count."""
    out = rows.filter(pl.col("instrument").str.starts_with("FUT")).collect().sort(["symbol", "date", "expiry"])
    path.parent.mkdir(parents=True, exist_ok=True)
    out.write_parquet(path, compression="zstd", row_group_size=10_000)
    return out.height


def write_fo_months(rows: pl.LazyFrame, greeks: pl.LazyFrame, out_dir: Path) -> int:
    """Write one file per symbol and month under `out_dir`; returns how many.

    Works through a few symbols at a time: joining a whole year at once needs over 9 GB.
    """
    batches, size = [[]], 0
    for symbol, n in rows.group_by("symbol").len().sort("symbol").collect().iter_rows():
        if size + n > BATCH_ROWS and batches[-1]:
            batches.append([])
            size = 0
        batches[-1].append(symbol)
        size += n
    written = 0
    for symbols in batches:
        pick = pl.col("symbol").is_in(symbols)
        df = with_greeks(rows.filter(pick), greeks.filter(pick)).collect()
        months = df.with_columns(pl.col("date").dt.strftime("%Y-%m").alias("_m"))
        for (month, symbol), part in months.partition_by(["_m", "symbol"], as_dict=True, maintain_order=True).items():
            path = out_dir / month / f"{symbol}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            part.drop("_m").write_parquet(path, compression="zstd", row_group_size=10_000)
            written += 1
    return written
