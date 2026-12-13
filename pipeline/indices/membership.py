"""Apply observed daily snapshot changes to the membership table."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import polars as pl

from pipeline.indices.reconstruct import MEMBERSHIP_SCHEMA
from pipeline.indices.snapshot import CHANGE_SCHEMA

CHANGES_SCHEMA: dict[str, pl.DataType] = {**CHANGE_SCHEMA, "effective": pl.Date, "source": pl.Utf8}
EVENTS_SCHEMA: dict[str, pl.DataType] = {
    "effective": pl.Date,
    "index": pl.Utf8,
    "action": pl.Utf8,
    "isin": pl.Utf8,
    "isin_key": pl.Utf8,
    "symbol": pl.Utf8,
    "name": pl.Utf8,
    "source": pl.Utf8,
}
LOOKBACK = 10
LOOKAHEAD = 5


def membership_path(out_dir: Path) -> Path:
    return out_dir / "indices" / "membership.parquet"


def read_table(path: Path, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame(schema=schema)
    return pl.read_parquet(path).cast(schema)  # type: ignore[arg-type]


def refine(changes: pl.DataFrame, events: pl.DataFrame) -> pl.DataFrame:
    """Effective date and source for each observed change.

    A release event for the same index, ISIN key and action whose effective
    date falls between the previous snapshot (less LOOKBACK days) and the
    observation (plus LOOKAHEAD) supplies the date. Otherwise the observation
    date stands, sourced to the snapshot.
    """
    rows = []
    ev = events.filter(pl.col("isin_key").is_not_null())
    for c in changes.iter_rows(named=True):
        lo = (c["prev_snapshot"] or c["date"]) - timedelta(days=LOOKBACK)
        hi = c["date"] + timedelta(days=LOOKAHEAD)
        hit = ev.filter(
            (pl.col("index") == c["index"])
            & (pl.col("isin_key") == c["isin_key"])
            & (pl.col("action") == c["action"])
            & pl.col("effective").is_between(lo, hi)
        ).sort("effective", descending=True)
        if hit.height:
            rows.append({**c, "effective": hit["effective"][0], "source": hit["source"][0]})
        else:
            rows.append({**c, "effective": c["date"], "source": f"snapshot:{c['date'].isoformat()}"})
    return pl.DataFrame(rows, schema=CHANGES_SCHEMA)


def seed(snapshot: pl.DataFrame, indices: set[str] | None = None) -> pl.DataFrame:
    s = snapshot if indices is None else snapshot.filter(pl.col("index").is_in(sorted(indices)))
    d = s["date"][0] if s.height else None
    return s.select(
        "index",
        "isin",
        "isin_key",
        "symbol",
        pl.col("date").alias("valid_from"),
        pl.lit(None, dtype=pl.Date).alias("valid_to"),
        pl.lit(f"snapshot:{d.isoformat()}" if d else "").alias("source"),
    ).cast(MEMBERSHIP_SCHEMA)  # type: ignore[arg-type]


def apply_changes(membership: pl.DataFrame, changes: pl.DataFrame, snapshot: pl.DataFrame) -> pl.DataFrame:
    """Close exits, open entries, and roll symbol or ISIN changes of continuing members."""
    rows = membership.to_dicts()
    open_at = {(r["index"], r["isin_key"]): r for r in rows if r["valid_to"] is None}
    for c in changes.sort(["effective", "action"], descending=[False, True]).iter_rows(named=True):
        k = (c["index"], c["isin_key"])
        if c["action"] == "out" and k in open_at:
            open_at.pop(k)["valid_to"] = c["effective"] - timedelta(days=1)
        elif c["action"] == "in" and k not in open_at:
            r = {"index": c["index"], "isin": c["isin"], "isin_key": c["isin_key"], "symbol": c["symbol"],
                 "valid_from": c["effective"], "valid_to": None, "source": c["source"]}
            rows.append(r)
            open_at[k] = r
    if snapshot.height:
        d = snapshot["date"][0]
        for s in snapshot.iter_rows(named=True):
            r = open_at.get((s["index"], s["isin_key"]))
            if r and (r["symbol"], r["isin"]) != (s["symbol"], s["isin"]) and r["valid_from"] < d:
                r["valid_to"] = d - timedelta(days=1)
                n = {**r, "isin": s["isin"], "symbol": s["symbol"], "valid_from": d, "valid_to": None}
                rows.append(n)
                open_at[(s["index"], s["isin_key"])] = n
        missing = set(snapshot["index"]) - {i for i, _k in open_at}
        if missing:
            rows += seed(snapshot, missing).to_dicts()
    return pl.DataFrame(rows, schema=MEMBERSHIP_SCHEMA).sort(["index", "valid_from", "symbol"])


def merge_changes(old: pl.DataFrame, new: pl.DataFrame) -> pl.DataFrame:
    return (
        pl.concat([old, new], how="vertical_relaxed")
        .unique(subset=["date", "index", "action", "isin_key"], keep="last")
        .sort(["date", "index", "action", "isin_key"])
    )


def write_table(df: pl.DataFrame, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(path, compression="zstd")
    return path


def as_of(membership: pl.DataFrame, index: str, on: date) -> pl.DataFrame:
    return membership.filter(
        (pl.col("index") == index)
        & (pl.col("valid_from") <= on)
        & (pl.col("valid_to").is_null() | (pl.col("valid_to") >= on))
    )
