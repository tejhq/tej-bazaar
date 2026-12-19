"""Schemas, keys, ISIN join and the per-year parquet writer for event datasets."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any

import polars as pl

DEALS_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.Date,
    "symbol": pl.Utf8,
    "isin": pl.Utf8,
    "deal_type": pl.Utf8,
    "client": pl.Utf8,
    "client_norm": pl.Utf8,
    "side": pl.Utf8,
    "qty": pl.Int64,
    "price": pl.Float64,
    "value": pl.Float64,
    "remarks": pl.Utf8,
    "is_prop": pl.Boolean,
}

INSIDER_SCHEMA: dict[str, pl.DataType] = {
    "broadcast_at": pl.Datetime("us"),
    "symbol": pl.Utf8,
    "isin": pl.Utf8,
    "person": pl.Utf8,
    "category": pl.Utf8,
    "security_type": pl.Utf8,
    "txn_type": pl.Utf8,
    "side": pl.Utf8,
    "mode": pl.Utf8,
    "qty": pl.Int64,
    "value": pl.Float64,
    "price": pl.Float64,
    "pre_qty": pl.Int64,
    "pre_pct": pl.Float64,
    "post_qty": pl.Int64,
    "post_pct": pl.Float64,
    "trade_from": pl.Date,
    "trade_to": pl.Date,
    "intimated_on": pl.Date,
    "exchange": pl.Utf8,
    "filing_id": pl.Utf8,
    "record_id": pl.Utf8,
    "submission": pl.Utf8,
    "source": pl.Utf8,
}

SAST_SCHEMA: dict[str, pl.DataType] = {
    "broadcast_at": pl.Datetime("us"),
    "symbol": pl.Utf8,
    "isin": pl.Utf8,
    "acquirer": pl.Utf8,
    "is_promoter": pl.Boolean,
    "regulation": pl.Utf8,
    "mode": pl.Utf8,
    "side": pl.Utf8,
    "qty": pl.Int64,
    "pct": pl.Float64,
    "post_qty": pl.Int64,
    "post_pct": pl.Float64,
    "trade_from": pl.Date,
    "trade_to": pl.Date,
    "filing_id": pl.Utf8,
    "source": pl.Utf8,
}

PLEDGES_SCHEMA: dict[str, pl.DataType] = {
    "broadcast_at": pl.Datetime("us"),
    "symbol": pl.Utf8,
    "isin": pl.Utf8,
    "promoter": pl.Utf8,
    "lender": pl.Utf8,
    "event": pl.Utf8,
    "encumbrance_type": pl.Utf8,
    "qty": pl.Int64,
    "pre_pct": pl.Float64,
    "post_pct": pl.Float64,
    "event_date": pl.Date,
    "filing_id": pl.Utf8,
}

SCHEMAS = {
    "deals": DEALS_SCHEMA,
    "insider": INSIDER_SCHEMA,
    "sast": SAST_SCHEMA,
    "pledges": PLEDGES_SCHEMA,
}
DATE_COL = {"deals": "date", "insider": "broadcast_at", "sast": "broadcast_at", "pledges": "broadcast_at"}
KEYS = {
    "deals": ["date", "symbol", "deal_type", "client", "side", "qty", "price"],
    "insider": ["record_id"],
    "sast": ["source", "filing_id", "symbol", "acquirer", "mode", "trade_from", "trade_to", "qty", "post_qty"],
    "pledges": ["filing_id"],
}
DATASETS = list(SCHEMAS)
FAR_FUTURE = date(2100, 1, 1)


def empty(dataset: str) -> pl.DataFrame:
    return pl.DataFrame(schema=SCHEMAS[dataset])


def frame(dataset: str, rows: list[dict[str, Any]]) -> pl.DataFrame:
    schema = SCHEMAS[dataset]
    if not rows:
        return empty(dataset)
    return pl.DataFrame([{c: r.get(c) for c in schema} for r in rows], schema=schema, orient="row")


def year_path(out_root: Path, dataset: str, year: int) -> Path:
    return out_root / "events" / dataset / f"year={year}" / f"{dataset}_{year}.parquet"


def year_key(dataset: str, year: int) -> str:
    return f"events/{dataset}/year={year}/{dataset}_{year}.parquet"


INSIDER_CONTENT = [
    "person", "category", "security_type", "txn_type", "mode", "qty", "value",
    "pre_qty", "post_qty", "trade_from", "trade_to", "isin",
]  # fmt: skip
INSIDER_WINDOW = timedelta(days=7)


def _insider_cross_symbol(df: pl.DataFrame) -> pl.DataFrame:
    """Drop copies of one filing recorded under a second symbol of the same ISIN.

    Rows agree on every content field including a non-null ISIN and were
    broadcast within `INSIDER_WINDOW` of the latest copy, which is kept.
    """
    c = INSIDER_CONTENT
    gone = (
        df.filter(pl.col("isin").is_not_null())
        .with_columns(
            pl.col("symbol").n_unique().over(c).alias("_ns"),
            pl.col("symbol").sort_by("broadcast_at").last().over(c).alias("_sym"),
            pl.col("broadcast_at").max().over(c).alias("_ts"),
        )
        .filter((pl.col("_ns") > 1) & (pl.col("symbol") != pl.col("_sym")) & (pl.col("_ts") - pl.col("broadcast_at") <= INSIDER_WINDOW))
        .select("record_id")
    )
    return df.join(gone, on="record_id", how="anti")


def dedupe(df: pl.DataFrame, dataset: str) -> pl.DataFrame:
    """One row per contract key, the last occurrence winning."""
    df = df.unique(subset=KEYS[dataset], keep="last", maintain_order=True)
    return _insider_cross_symbol(df) if dataset == "insider" else df


def sort_rows(df: pl.DataFrame, dataset: str) -> pl.DataFrame:
    by = ["symbol", DATE_COL[dataset], *(k for k in KEYS[dataset] if k not in ("symbol", DATE_COL[dataset]))]
    return df.sort(by, nulls_last=True)


def load_isin_ref(symbol_history: Path | None, current_lists: list[Path] | None = None) -> tuple[pl.DataFrame, dict[str, str]]:
    """Read symbol_history intervals and the current-listing fallback map (symbol -> ISIN)."""
    hist = pl.DataFrame(schema={"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date})
    if symbol_history is not None and symbol_history.exists():
        hist = pl.read_parquet(symbol_history).select("isin", "symbol", "valid_from", "valid_to")
    current: dict[str, str] = {}
    for p in current_lists or []:
        if not p.exists():
            continue
        df = pl.read_csv(p, infer_schema=False, truncate_ragged_lines=True)
        df = df.rename({c: c.strip().upper() for c in df.columns})
        isin_col = next((c for c in df.columns if c.startswith("ISIN")), None)
        if "SYMBOL" not in df.columns or isin_col is None:
            continue
        for sym, isin in df.select("SYMBOL", isin_col).iter_rows():
            if sym and isin:
                current.setdefault(sym.strip(), isin.strip())
    return hist, current


LINEAGE_HOPS = 6


def _nearest(need: pl.DataFrame, h: pl.DataFrame, tolerance_days: int) -> pl.DataFrame:
    cand = need.join(h, on="symbol", how="inner").with_columns(
        pl.when(pl.col("_d") < pl.col("valid_from"))
        .then((pl.col("valid_from") - pl.col("_d")).dt.total_days())
        .when(pl.col("_d") > pl.col("valid_to"))
        .then((pl.col("_d") - pl.col("valid_to")).dt.total_days())
        .otherwise(0)
        .alias("_dist")
    ).filter(pl.col("_dist") <= tolerance_days)
    if "_stem" in need.columns:
        cand = cand.filter(pl.col("isin").str.slice(0, 7) == pl.col("_stem"))
    return (
        cand.sort(["_rid", "_dist", "isin"])
        .group_by("_rid", maintain_order=True)
        .agg(pl.col("isin").first().alias("_isin"))
    )


def _lineage(need: pl.DataFrame, h: pl.DataFrame, tolerance_days: int) -> pl.DataFrame:
    """Resolve records dated before or between a symbol's intervals by walking renames backwards.

    The next interval of the symbol after the record date gives an ISIN. If
    another symbol held that ISIN earlier, the record is either inside that
    span (same ISIN) or older, in which case the lookup repeats on the older
    symbol, restricted to the same issuer code. With no earlier holder, the
    ISIN is taken only when no other ISIN can have preceded it: the symbol
    only ever had one ISIN, or the ISIN is the issuer's first equity serial.
    """
    single = h.group_by("symbol").agg(pl.col("isin").n_unique().alias("_n"))
    prev = h.select(
        "isin", pl.col("symbol").alias("_ps"), pl.col("valid_from").alias("_pf"), pl.col("valid_to").alias("_pt")
    )
    found = []
    pending = need.with_columns(pl.lit(None, dtype=pl.Utf8).alias("_stem"))
    for hop in range(LINEAGE_HOPS):
        if pending.is_empty():
            break
        if hop:
            hit = _nearest(pending, h, tolerance_days)
            found.append(hit)
            pending = pending.filter(~pl.col("_rid").is_in(hit["_rid"].implode()))
        nxt = (
            pending.join(h, on="symbol", how="inner")
            .filter(pl.col("valid_from") > pl.col("_d"))
            .sort(["_rid", "valid_from"])
            .group_by("_rid", maintain_order=True)
            .first()
            .filter(pl.col("_stem").is_null() | (pl.col("isin").str.slice(0, 7) == pl.col("_stem")))
            .select("_rid", "symbol", "_d", "_stem", "isin", "valid_from")
        )
        k = (
            nxt.join(prev, on="isin", how="inner")
            .filter((pl.col("_ps") != pl.col("symbol")) & (pl.col("_pt") < pl.col("valid_from")))
            .sort(["_rid", "_pt"])
            .group_by("_rid", maintain_order=True)
            .last()
        )
        found.append(k.filter(pl.col("_pf") <= pl.col("_d")).select("_rid", pl.col("isin").alias("_isin")))
        orphan = nxt.join(k.select("_rid"), on="_rid", how="anti")
        earlier = (
            orphan.join(h.select("symbol", pl.col("isin").alias("_bi"), pl.col("valid_from").alias("_bt")), on="symbol")
            .filter(pl.col("_bt") <= pl.col("_d"))
            .sort(["_rid", "_bt"])
            .group_by("_rid", maintain_order=True)
            .last()
        )
        gap = earlier.filter(pl.col("_bi") == pl.col("isin")).select("_rid", pl.col("isin").alias("_isin"))
        first = (
            orphan.join(earlier.select("_rid"), on="_rid", how="anti")
            .join(single, on="symbol")
            .filter((pl.col("_n") == 1) | (pl.col("isin").str.slice(9, 2) == "01"))
            .select("_rid", pl.col("isin").alias("_isin"))
        )
        found += [gap, first]
        pending = k.filter(pl.col("_pf") > pl.col("_d")).select(
            "_rid", pl.col("_ps").alias("symbol"), "_d", pl.col("isin").str.slice(0, 7).alias("_stem")
        )
    return pl.concat(found) if found else pl.DataFrame(schema={"_rid": pl.UInt32, "_isin": pl.Utf8})


def attach_isin(
    df: pl.DataFrame,
    hist: pl.DataFrame,
    current: dict[str, str] | None = None,
    *,
    on: str,
    tolerance_days: int = 30,
) -> pl.DataFrame:
    """Fill null `isin` from symbol_history at the record date.

    The interval covering the date wins (the latest interval of a still-trading
    symbol is open-ended). Failing that, the nearest interval of the same
    symbol within `tolerance_days`. Records dated before a symbol's history
    (NSE stamps old filings with the company's current symbol after a rename)
    are resolved through `_lineage`. Symbols symbol_history never saw (SME,
    recent listings) fall back to the current NSE listing files.
    """
    if df.is_empty():
        return df
    d = pl.col(on).cast(pl.Date) if df.schema[on] != pl.Date else pl.col(on)
    work = df.with_row_index("_rid").with_columns(d.alias("_d"))
    need = work.filter(pl.col("isin").is_null() & pl.col("symbol").is_not_null()).select("_rid", "symbol", "_d")
    if need.is_empty():
        return df
    found = pl.DataFrame(schema={"_rid": pl.UInt32, "_isin": pl.Utf8})
    if not hist.is_empty():
        last = hist["valid_to"].max()
        h = hist.select("isin", "symbol", "valid_from", "valid_to").with_columns(
            pl.when(pl.col("valid_to") >= last).then(pl.lit(FAR_FUTURE)).otherwise(pl.col("valid_to")).alias("valid_to")
        )
        found = _nearest(need, h, tolerance_days)
        rest = need.filter(~pl.col("_rid").is_in(found["_rid"].implode()))
        found = pl.concat([found, _lineage(rest, h, tolerance_days)])
    if current:
        known = set(hist["symbol"].to_list()) if not hist.is_empty() else set()
        fb = need.filter(~pl.col("_rid").is_in(found["_rid"].implode()) & ~pl.col("symbol").is_in(list(known)))
        if not fb.is_empty():
            fb = fb.with_columns(pl.col("symbol").replace_strict(current, default=None).alias("_isin")).filter(
                pl.col("_isin").is_not_null()
            )
            found = pl.concat([found, fb.select("_rid", "_isin")])
    found = found.unique("_rid", keep="first", maintain_order=True)
    out = work.join(found, on="_rid", how="left").with_columns(pl.coalesce("isin", "_isin").alias("isin"))
    return out.drop("_rid", "_d", "_isin")


def merge_years(
    new: pl.DataFrame,
    dataset: str,
    out_root: Path,
) -> dict[int, tuple[int, int]]:
    """Upsert `new` into the per-year parquet files. Returns {year: (rows_before, rows_after)}."""
    schema = SCHEMAS[dataset]
    col = DATE_COL[dataset]
    new = new.filter(pl.col(col).is_not_null())
    out: dict[int, tuple[int, int]] = {}
    for (year,), part in new.group_by(pl.col(col).dt.year().alias("_y")):
        part = part.drop("_y") if "_y" in part.columns else part
        path = year_path(out_root, dataset, int(year))
        before = 0
        if path.exists():
            old = pl.read_parquet(path).cast(schema).select(list(schema))
            before = old.height
            part = pl.concat([old, part.select(list(schema))])
        merged = sort_rows(dedupe(part, dataset), dataset)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".parquet.part")
        merged.write_parquet(tmp, compression="zstd", row_group_size=50_000)
        tmp.replace(path)
        out[int(year)] = (before, merged.height)
    return dict(sorted(out.items()))


def pull_years_from_r2(
    out_root: Path,
    dataset: str,
    years: list[int],
    bucket: str,
    client: Any | None = None,
) -> list[int]:
    """Overwrite local year files with the bucket's copy, where the bucket has one."""
    from pipeline.publish_r2 import _build_client

    s3 = client or _build_client(None, None, None)
    got = []
    for y in years:
        key = year_key(dataset, y)
        try:
            s3.head_object(Bucket=bucket, Key=key)
        except Exception as e:  # noqa: BLE001
            if "404" in str(e) or "Not Found" in str(e) or "NoSuchKey" in str(e):
                continue
            raise
        path = year_path(out_root, dataset, y)
        path.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(bucket, key, str(path))
        got.append(y)
    return got
