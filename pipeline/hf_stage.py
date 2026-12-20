"""Stage a tree for HuggingFace with every time series cut at the start of
the month. The API and R2 keep the daily files."""

from __future__ import annotations

import shutil
from datetime import date, timedelta
from pathlib import Path

import polars as pl

DATE_COLUMNS = {
    "nse": "date",
    "bse": "date",
    "prices_adjusted": "date",
    "delivery": "date",
    "actions": "ex_date",
    "demerger_factors": "ex_date",
    "metrics": "date",
    "universe": "rebalance_date",
}
UNLAGGED = {"symbol_history", "instruments"}


class StageError(RuntimeError):
    pass


def month_start(d: date) -> date:
    return d.replace(day=1)


def hf_cutoff(d: date) -> date:
    """First day of the previous month: HF ends at the close of the month
    before last, so it always trails the API by more than a month."""
    return month_start(month_start(d) - timedelta(days=1))


def date_column(rel: Path) -> str | None:
    top = rel.parts[0] if len(rel.parts) > 1 else ""
    if top in DATE_COLUMNS:
        return DATE_COLUMNS[top]
    if top in UNLAGGED:
        return None
    raise StageError(f"{rel}: no HF lag rule for this tree")


def stage_for_hf(src: Path, dst: Path, cutoff: date) -> tuple[list[Path], list[str]]:
    """Copy src to dst keeping only rows dated before cutoff.

    Returns the staged parquet files and the relative paths removed, so the
    publish can delete those on HF too."""
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    kept_files: list[Path] = []
    removed: list[str] = []
    for p in sorted(dst.rglob("*.parquet")):
        rel = p.relative_to(dst)
        col = date_column(rel)
        if col is None:
            kept_files.append(p)
            continue
        if p.stem.endswith("_latest"):
            p.unlink()
            removed.append(rel.as_posix())
            continue
        df = pl.read_parquet(p)
        if col not in df.columns:
            raise StageError(f"{rel}: missing date column {col}")
        kept = df.filter(pl.col(col).cast(pl.Date) < cutoff)
        if kept.is_empty():
            p.unlink()
            removed.append(rel.as_posix())
            continue
        if kept.height != df.height:
            kept.write_parquet(p)
        kept_files.append(p)
    return kept_files, removed
