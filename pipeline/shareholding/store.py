"""Schema, dedupe, ISIN join and the single-file parquet writer for shareholding."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl

from pipeline.events.store import attach_isin

SCHEMA: dict[str, pl.DataType] = {
    "symbol": pl.Utf8,
    "isin": pl.Utf8,
    "isin_reported": pl.Utf8,
    "company": pl.Utf8,
    "period_end": pl.Date,
    "is_quarter_end": pl.Boolean,
    "broadcast_at": pl.Datetime("us"),
    "submitted_on": pl.Date,
    "promoter_pct": pl.Float64,
    "public_pct": pl.Float64,
    "dr_pct": pl.Float64,
    "employee_trust_pct": pl.Float64,
    "is_revised": pl.Boolean,
    "revised_on": pl.Date,
    "revision_remark": pl.Utf8,
    "record_id": pl.Utf8,
    "xbrl_url": pl.Utf8,
    "source": pl.Utf8,
}
KEY = ["symbol", "period_end"]
VERSION = ["broadcast_at", "revised_on", "_rid"]
SUM_TOLERANCE = 0.05


def out_path(out_root: Path) -> Path:
    return out_root / "fundamentals" / "shareholding" / "nse.parquet"


def frame(rows: list[dict[str, Any]]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=SCHEMA)
    return pl.DataFrame([{c: r.get(c) for c in SCHEMA} for r in rows], schema=SCHEMA, orient="row")


def dedupe(df: pl.DataFrame) -> pl.DataFrame:
    """One row per symbol and period, the latest broadcast (then revision, then record id) winning.

    A record seen in several sources keeps the ISIN any copy reported.
    """
    if df.is_empty():
        return df
    df = df.with_columns(
        pl.col("isin_reported").drop_nulls().first().over("record_id").alias("_ri"),
        pl.col("record_id").cast(pl.Int64, strict=False).alias("_rid"),
    ).with_columns(
        pl.when(pl.col("record_id").is_not_null())
        .then(pl.coalesce("isin_reported", "_ri"))
        .otherwise(pl.col("isin_reported"))
        .alias("isin_reported")
    )
    with_id = df.filter(pl.col("record_id").is_not_null()).unique("record_id", keep="last", maintain_order=True)
    df = pl.concat([with_id, df.filter(pl.col("record_id").is_null())])
    df = df.filter(pl.col("symbol").is_not_null() & pl.col("period_end").is_not_null())
    df = df.sort([*KEY, *VERSION], nulls_last=False, maintain_order=True).unique(KEY, keep="last", maintain_order=True)
    return df.drop("_ri", "_rid")


def sort_rows(df: pl.DataFrame) -> pl.DataFrame:
    return df.sort(KEY)


def finish(df: pl.DataFrame, hist: pl.DataFrame, current: dict[str, str] | None = None) -> pl.DataFrame:
    """Dedupe, set `isin` from symbol_history at the period end, sort.

    NSE's own `isin` field is a company master value, the same on every
    period (often a pre-split or partly-paid ISIN), so it is kept as
    `isin_reported` and used only when nothing else resolves and it is a
    plain equity ISIN.
    """
    df = dedupe(df.select(list(SCHEMA))).with_columns(pl.lit(None, dtype=pl.Utf8).alias("isin"))
    df = attach_isin(df, hist, current, on="period_end")
    rep = pl.when(pl.col("isin_reported").str.starts_with("INE")).then(pl.col("isin_reported"))
    df = df.with_columns(pl.coalesce("isin", rep).alias("isin"))
    return sort_rows(df.select(list(SCHEMA)))


def merge(path: Path, new: pl.DataFrame, hist: pl.DataFrame, current: dict[str, str] | None = None) -> tuple[int, pl.DataFrame]:
    """Upsert `new` into the parquet at `path`. Returns (rows_before, merged)."""
    before = 0
    parts = []
    if path.exists():
        old = pl.read_parquet(path).cast(SCHEMA).select(list(SCHEMA))
        before = old.height
        parts.append(old)
    parts.append(new.select(list(SCHEMA)))
    merged = finish(pl.concat(parts), hist, current)
    return before, merged


def write(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.part")
    df.write_parquet(tmp, compression="zstd", row_group_size=50_000)
    tmp.replace(path)


def quality(df: pl.DataFrame) -> dict[str, Any]:
    """Coverage and sanity counts for a build summary."""
    if df.is_empty():
        return {"rows": 0}
    parts = pl.sum_horizontal(
        pl.col("promoter_pct").fill_null(0),
        pl.col("public_pct").fill_null(0),
        pl.col("dr_pct").fill_null(0),
        pl.col("employee_trust_pct").fill_null(0),
    )
    q = df.filter(pl.col("is_quarter_end"))
    per = q.group_by("symbol").agg(
        pl.len().alias("n"),
        pl.col("period_end").min().alias("first"),
        pl.col("period_end").max().alias("last"),
    ).with_columns(
        (((pl.col("last").dt.year() - pl.col("first").dt.year()) * 12 + pl.col("last").dt.month() - pl.col("first").dt.month()) // 3 + 1).alias("expected")
    )
    return {
        "rows": df.height,
        "symbols": df["symbol"].n_unique(),
        "first_period": df["period_end"].min(),
        "last_period": df["period_end"].max(),
        "off_quarter": df.height - q.height,
        "revised": int(df["is_revised"].sum()),
        "isin_null": df["isin"].null_count(),
        "pct_null": df.filter(pl.col("promoter_pct").is_null() | pl.col("public_pct").is_null()).height,
        "sum_off": df.filter((parts - 100).abs() > SUM_TOLERANCE).height,
        "symbols_with_gaps": per.filter(pl.col("n") < pl.col("expected")).height,
        "missing_quarters": int((per["expected"] - per["n"]).clip(lower_bound=0).sum()),
        "xbrl": df["xbrl_url"].is_not_null().sum(),
    }
