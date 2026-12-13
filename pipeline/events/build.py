"""Fetch, normalize, join ISIN and upsert one event dataset into its year files."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from pipeline.events import sources, store
from pipeline.events.client import NseClient


@dataclass
class BuildResult:
    dataset: str
    rows: int
    isin_matched: int
    years: dict[int, tuple[int, int]] = field(default_factory=dict)
    stats: sources.Stats = field(default_factory=sources.Stats)


def collect(
    dataset: str,
    client: NseClient,
    raw: Path,
    start: date,
    end: date,
    today: date,
    stats: sources.Stats,
    *,
    latest_deals: bool = False,
    progress: Callable[[str], None] | None = None,
) -> pl.DataFrame:
    if dataset == "deals":
        return sources.collect_deals(client, raw, start, end, today, stats, latest=latest_deals)
    if dataset == "insider":
        return sources.collect_insider(client, raw, start, end, today, stats, progress)
    if dataset == "sast":
        return sources.collect_sast(client, raw, start, end, today, stats)
    if dataset == "pledges":
        return sources.collect_pledges(client, raw, start, end, today, stats)
    raise ValueError(f"unknown dataset {dataset!r}")


def finish(df: pl.DataFrame, dataset: str, hist: pl.DataFrame, current: dict[str, str]) -> pl.DataFrame:
    """ISIN join at the record date, then dedupe on the contract key."""
    df = store.attach_isin(df, hist, current, on=store.DATE_COL[dataset])
    return store.dedupe(df.select(list(store.SCHEMAS[dataset])), dataset)


def run(
    dataset: str,
    client: NseClient,
    data_dir: Path,
    start: date,
    end: date,
    *,
    today: date,
    hist: pl.DataFrame,
    current: dict[str, str],
    latest_deals: bool = False,
    from_r2_bucket: str | None = None,
    progress: Callable[[str], None] | None = None,
) -> BuildResult:
    stats = sources.Stats()
    df = collect(
        dataset, client, data_dir / "raw", start, end, today, stats, latest_deals=latest_deals, progress=progress
    )
    df = finish(df, dataset, hist, current)
    out_root = data_dir / "out"
    if from_r2_bucket:
        years = sorted({int(y) for y in df[store.DATE_COL[dataset]].dt.year().drop_nulls().unique()})
        store.pull_years_from_r2(out_root, dataset, years, from_r2_bucket)
    years = store.merge_years(df, dataset, out_root)
    return BuildResult(
        dataset=dataset,
        rows=df.height,
        isin_matched=df["isin"].is_not_null().sum(),
        years=years,
        stats=stats,
    )
