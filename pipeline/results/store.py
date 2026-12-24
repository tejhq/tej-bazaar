"""Schemas, point-in-time selection and parquet writers for quarterly results."""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from pipeline.results import scale
from pipeline.results.parse import VALUE_FIELDS

PARSER_VERSION = 2
ISIN_PATTERN = r"^IN[A-Z0-9]{10}$"
ISIN_RE = re.compile(ISIN_PATTERN)
# Flags set by `assemble` from all filings together, recomputed on every build.
YTD_ONLY = "ytd_only_filing"
MISLABELLED = "period_mislabelled"
YTD_DIFFERS = "ytd_differs"
NPA_ZERO = "npa_ratio_zero"
LATE = "late_broadcast"
# Set with the null it explains, and kept: the filed value is gone from a stored row.
RATIO_SMALL = "ratio_too_small"
DERIVED_FLAGS = (YTD_ONLY, MISLABELLED, YTD_DIFFERS, NPA_ZERO, LATE, scale.SCALE)
LATE_DAYS = 2

FILING_SCHEMA: dict[str, pl.DataType] = {
    "filing_id": pl.Utf8,
    "symbol": pl.Utf8,
    "company": pl.Utf8,
    "quarter_end": pl.Date,
    "nature": pl.Utf8,
    "format": pl.Utf8,
    "audited": pl.Boolean,
    "type_sub": pl.Utf8,
    "is_revision": pl.Boolean,
    "broadcast_at": pl.Datetime("us"),
    "broadcast_src": pl.Utf8,
    "created_at": pl.Datetime("us"),
    "revised_at": pl.Datetime("us"),
    "revision_remark": pl.Utf8,
    "xbrl_url": pl.Utf8,
    "listing_source": pl.Utf8,
    "status": pl.Utf8,
    "reason": pl.Utf8,
    "n_periods": pl.Int16,
    "fetched_at": pl.Datetime("us"),
}

PARSED_SCHEMA: dict[str, pl.DataType] = {
    "filing_id": pl.Utf8,
    "isin_xbrl": pl.Utf8,
    "symbol_xbrl": pl.Utf8,
    "nature_xbrl": pl.Utf8,
    "format_xbrl": pl.Utf8,
    "period_start": pl.Date,
    "period_end": pl.Date,
    "period_months": pl.Int8,
    "is_reporting_period": pl.Boolean,
    "period_audited": pl.Boolean,
    "currency": pl.Utf8,
    "level_of_rounding": pl.Utf8,
    **{f: pl.Float64 for f in VALUE_FIELDS},
    "flags": pl.Utf8,
    "parser_version": pl.Int16,
}

SCHEMA: dict[str, pl.DataType] = {
    "isin": pl.Utf8,
    "isin_reported": pl.Utf8,
    "symbol": pl.Utf8,
    "company": pl.Utf8,
    "nature": pl.Utf8,
    "format": pl.Utf8,
    "period_start": pl.Date,
    "period_end": pl.Date,
    "period_months": pl.Int8,
    "is_reporting_period": pl.Boolean,
    "audited": pl.Boolean,
    "broadcast_at": pl.Datetime("us"),
    "broadcast_src": pl.Utf8,
    "is_revision": pl.Boolean,
    "type_sub": pl.Utf8,
    "currency": pl.Utf8,
    "level_of_rounding": pl.Utf8,
    **{f: pl.Float64 for f in VALUE_FIELDS},
    "flags": pl.Utf8,
    "filing_id": pl.Utf8,
    "xbrl_url": pl.Utf8,
    "fetched_at": pl.Datetime("us"),
    "parser_version": pl.Int16,
}
KEY = ["isin", "period_end", "period_months", "nature"]
ROW_ID = ["filing_id", "period_start", "period_end"]


def out_path(out_root: Path) -> Path:
    return out_root / "fundamentals" / "results" / "nse.parquet"


def filings_path(out_root: Path) -> Path:
    return out_root / "fundamentals" / "results" / "nse_filings.parquet"


def frame(rows: list[dict[str, Any]], schema: dict[str, pl.DataType]) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame([{c: r.get(c) for c in schema} for r in rows], schema=schema, orient="row")


def read(path: Path, schema: dict[str, pl.DataType]) -> pl.DataFrame:
    if not path.exists():
        return pl.DataFrame(schema=schema)
    df = pl.read_parquet(path)
    if "isin_reported" in schema and "isin_reported" not in df.columns:
        df = df.with_columns(pl.col("isin").alias("isin_reported"))
    for c, t in schema.items():
        if c not in df.columns:
            df = df.with_columns(pl.lit(None, dtype=t).alias(c))
    return df.select(list(schema)).cast(schema)


def _fid(col: str = "filing_id") -> pl.Expr:
    """Filing sequence number: the id itself, or the first number in a legacy file name."""
    return pl.coalesce(
        pl.col(col).cast(pl.Int64, strict=False),
        pl.col(col).str.extract(r"_(\d+)_").cast(pl.Int64, strict=False),
        pl.col(col).str.extract(r"^L(\d+)$").cast(pl.Int64, strict=False),
    )


def _is_legacy(col: str = "filing_id") -> pl.Expr:
    return pl.col(col).cast(pl.Int64, strict=False).is_null()


def merge_filings(old: pl.DataFrame, new: pl.DataFrame) -> pl.DataFrame:
    """One row per filing id, the newer copy winning."""
    df = pl.concat([old.select(list(FILING_SCHEMA)), new.select(list(FILING_SCHEMA))])
    return df.unique("filing_id", keep="last", maintain_order=True).sort(_is_legacy(), _fid(), "filing_id")


def merge_parsed(old: pl.DataFrame, new: pl.DataFrame) -> pl.DataFrame:
    """Parsed periods for every filing; a filing parsed again replaces all its old rows."""
    redone = new["filing_id"].unique().implode()
    df = pl.concat([old.filter(~pl.col("filing_id").is_in(redone)), new]).select(list(PARSED_SCHEMA))
    return df.unique(ROW_ID, keep="last", maintain_order=True)


def assemble(parsed: pl.DataFrame, filings: pl.DataFrame, hist: pl.DataFrame, current: dict[str, str] | None = None) -> pl.DataFrame:
    """Join listing metadata onto parsed periods, resolve ISIN and symbol, set cross-filing flags."""
    meta = filings.filter(pl.col("status") == "ok").select(
        "filing_id", "symbol", "company", "nature", "format", "audited", "broadcast_at", "broadcast_src",
        "is_revision", "type_sub", "xbrl_url", "fetched_at",
    )
    df = parsed.join(meta, on="filing_id", how="inner")
    if df.is_empty():
        return pl.DataFrame(schema=SCHEMA)
    df = df.with_columns(
        pl.col("isin_xbrl").alias("isin_reported"),
        pl.coalesce("symbol", "symbol_xbrl").alias("symbol"),
        pl.coalesce("nature", "nature_xbrl").alias("nature"),
        pl.when(pl.col("format").is_in(["indas", "bank", "nbfc", "nonindas"])).then(pl.col("format")).otherwise(pl.col("format_xbrl")).alias("format"),
        pl.coalesce("period_audited", "audited").alias("audited"),
    )
    df = resolve_isin(df, hist, current)
    df = current_symbols(df, hist)
    df = drop_era_twins(df)
    df = cross_flags(df)
    return sort_rows(df.select(list(SCHEMA)))


def resolve_isin(df: pl.DataFrame, hist: pl.DataFrame, current: dict[str, str] | None = None) -> pl.DataFrame:
    """Set `isin` from symbol_history at the period end, then the current NSE lists.

    The filed value (`isin_reported`) is often mistyped, so it is used only for
    a symbol neither source knows, and never when symbol_history gives that
    ISIN to other symbols only. Last resort: any ISIN another row of the symbol has.
    """
    from pipeline.events.store import attach_isin

    df = attach_isin(df.with_columns(pl.lit(None, dtype=pl.Utf8).alias("isin")), hist, current, on="period_end")
    owned = hist["isin"].unique().implode() if not hist.is_empty() else pl.Series([], dtype=pl.Utf8).implode()
    good = pl.col("isin_reported").str.contains(ISIN_PATTERN).fill_null(False)
    free = pl.when(good & ~pl.col("isin_reported").is_in(owned)).then(pl.col("isin_reported"))
    known = set(hist["symbol"].to_list()) if not hist.is_empty() else set()
    df = df.with_columns(pl.coalesce("isin", free).alias("isin"))
    near = pl.col("isin").drop_nulls().mode().sort().first().over("symbol")
    df = df.with_columns(pl.coalesce("isin", near).alias("isin"))
    # A rename newer than symbol_history: the ISIN is known there under the old symbol.
    late = pl.when(good & ~pl.col("symbol").is_in(list(known))).then(pl.col("isin_reported"))
    return df.with_columns(pl.coalesce("isin", late, pl.when(good).then(pl.col("isin_reported"))).alias("isin"))


def symbol_map(hist: pl.DataFrame) -> dict[tuple[str, str], str]:
    """(isin, old symbol) -> symbol the same issuer trades under last, where they differ."""
    if hist.is_empty():
        return {}
    rows = hist.select("isin", "symbol", "valid_from", "valid_to").sort("valid_to", "valid_from").rows()
    by_isin: dict[str, tuple] = {}
    by_symbol: dict[tuple[str, str], tuple] = {}
    symbols: dict[str, set[str]] = {}
    for r in rows:
        by_isin[r[0]] = r
        by_symbol[(r[0][:7], r[1])] = r
        symbols.setdefault(r[0], set()).add(r[1])
    out = {}
    for isin in by_isin:
        cur = by_isin[isin]
        for _ in range(12):
            nxt = by_symbol[(cur[0][:7], cur[1])]
            nxt = max(nxt, by_isin[nxt[0]], key=lambda r: (r[3], r[2]))
            if nxt == cur:
                break
            cur = nxt
        for s in symbols[isin]:
            if s != cur[1]:
                out[(isin, s)] = cur[1]
    return out


def current_symbols(df: pl.DataFrame, hist: pl.DataFrame) -> pl.DataFrame:
    """Rename rows stored under an old symbol.

    symbol_history decides first. An ISIN still under two symbols for one
    company name (a rename newer than symbol_history, or a dead ticker in the
    listing) takes the symbol of its latest filing.
    """
    m = symbol_map(hist)
    if m:
        ren = pl.DataFrame([(i, s, n) for (i, s), n in m.items()], schema={"isin": pl.Utf8, "symbol": pl.Utf8, "_new": pl.Utf8}, orient="row")
        df = df.join(ren, on=["isin", "symbol"], how="left", maintain_order="left").with_columns(pl.coalesce("_new", "symbol").alias("symbol")).drop("_new")
    name = pl.col("company").str.to_lowercase().str.replace_all(r"\b(limited|ltd)\b|[^a-z0-9]", "").alias("_co")
    df = df.with_columns(name)
    last = (
        df.filter(pl.col("isin").is_not_null() & pl.col("_co").is_not_null() & pl.col("broadcast_at").is_not_null())
        .with_columns(_fid().alias("_f"))
        .sort("broadcast_at", "_f")
        .group_by("isin", "_co")
        .agg(pl.col("symbol").last().alias("_new"), pl.col("symbol").n_unique().alias("_n"))
        .filter(pl.col("_n") > 1)
        .drop("_n")
    )
    return df.join(last, on=["isin", "_co"], how="left", maintain_order="left").with_columns(pl.coalesce("_new", "symbol").alias("symbol")).drop("_new", "_co")


def rename_filings(filings: pl.DataFrame, facts: pl.DataFrame) -> pl.DataFrame:
    new = facts.select("filing_id", pl.col("symbol").alias("_new")).unique("filing_id")
    return filings.join(new, on="filing_id", how="left", maintain_order="left").with_columns(pl.coalesce("_new", "symbol").alias("symbol")).drop("_new")


def drop_era_twins(df: pl.DataFrame) -> pl.DataFrame:
    """One filing listed by both endpoints: keep the Integrated Filing copy.

    Twins share isin, nature and period, were broadcast on the same day, and agree on
    profit after tax. Anything else in both eras stays, as versions.
    """
    key = ["isin", "nature", "period_end", "period_months", "_day", "profit_after_tax"]
    df = df.with_columns(pl.col("broadcast_at").dt.date().alias("_day"))
    new = df.filter(~_is_legacy()).select(key).unique()
    twins = df.filter(_is_legacy()).join(new, on=key, how="semi").select("filing_id").unique()
    return df.join(twins, on="filing_id", how="anti", maintain_order="left").drop("_day")


def _add_flag(cond: pl.Expr, name: str) -> pl.Expr:
    return pl.when(cond.fill_null(False)).then(pl.concat_list("_fl", pl.lit([name]))).otherwise(pl.col("_fl")).alias("_fl")


def cross_flags(df: pl.DataFrame) -> pl.DataFrame:
    """Flags and `is_reporting_period` fixes that need every filing of a period.

    Some quarterly filers send a filing with only the half year in it, then (or
    before) one with the quarter and the year to date. Each file is
    self-consistent, but the period would then have two reporting lengths. The
    shorter wins and the year-to-date row loses `is_reporting_period`.
    """
    k = ["symbol", "nature", "period_end"]
    slip, small = scale.scale_slips(df), scale.small_ratios(df)
    df = df.with_columns(
        slip.alias("_slip"),
        *(small[f].alias(f"_low_{f}") for f in small.columns),
    ).with_columns(pl.when(~pl.col(f"_low_{f}")).then(pl.col(f)).alias(f) for f in small.columns)
    df = df.with_columns(pl.col("flags").fill_null("").str.split(",").alias("_fl")).with_columns(
        (pl.col("is_reporting_period") | pl.col("_fl").list.contains(YTD_ONLY)).alias("is_reporting_period"),
        pl.col("_fl").list.eval(pl.element().filter(~pl.element().is_in([*DERIVED_FLAGS, ""]))).alias("_fl"),
    )
    short = pl.col("period_months").filter(pl.col("is_reporting_period")).min().over(k)
    df = df.with_columns((pl.col("is_reporting_period") & (pl.col("period_months") > short)).fill_null(False).alias("_demote")).with_row_index("_r")
    vals = ["profit_after_tax", "total_income"]
    dem = df.filter("_demote").select("_r", "filing_id", *k, "period_months", *vals)
    sib = df.select(*k, pl.col("period_months").alias("_m"), pl.col("filing_id").alias("_f2"), *(pl.col(v).alias("_" + v) for v in vals))
    j = dem.join(sib, on=k, how="inner").filter(pl.col("filing_id") != pl.col("_f2"))
    eq = pl.all_horizontal(
        ((pl.col(v) - pl.col("_" + v)).abs() <= 0.001 * pl.max_horizontal(pl.col(v).abs(), pl.col("_" + v).abs())).fill_null(False) for v in vals
    )
    ev = j.group_by("_r").agg(
        (eq & (pl.col("_m") == pl.col("period_months"))).any().alias("_ytd"),
        (eq & (pl.col("_m") < pl.col("period_months"))).any().alias("_qtr"),
    )
    df = df.join(ev, on="_r", how="left", maintain_order="left").with_columns(pl.col("_ytd", "_qtr").fill_null(False))
    stamp = pl.col("filing_id").str.extract(r"_(\d{8})\d{6}(?:_|$)").str.to_date("%d%m%Y", strict=False)
    lag = (pl.col("broadcast_at").dt.date() - stamp).dt.total_days()
    for cond, name in (
        (pl.col("_demote"), YTD_ONLY),
        (pl.col("_demote") & pl.col("_qtr") & ~pl.col("_ytd"), MISLABELLED),
        (pl.col("_demote") & ~pl.col("_qtr") & ~pl.col("_ytd"), YTD_DIFFERS),
        ((pl.col("format") == "bank") & (pl.col("gross_npa_ratio") == 0), NPA_ZERO),
        (_is_legacy() & (lag > LATE_DAYS), LATE),
        (pl.col("_slip"), scale.SCALE),
        *((pl.col(f"_low_{f}"), f"{RATIO_SMALL}:{f}") for f in small.columns),
    ):
        df = df.with_columns(_add_flag(cond, name))
    return df.with_columns(
        (pl.col("is_reporting_period") & ~pl.col("_demote")).alias("is_reporting_period"),
        pl.when(pl.col("_fl").list.len() > 0).then(pl.col("_fl").list.unique().list.sort().list.join(",")).alias("flags"),
    ).drop("_fl", "_demote", "_r", "_ytd", "_qtr", "_slip", *(f"_low_{f}" for f in small.columns))


def sort_rows(df: pl.DataFrame) -> pl.DataFrame:
    return df.with_columns(_fid().alias("_f")).sort(
        ["symbol", "period_end", "nature", "period_months", "broadcast_at", "_f", "filing_id", "period_start"], nulls_last=True
    ).drop("_f")


def as_of(df: pl.DataFrame, when: date | datetime, *, quarters_only: bool = False) -> pl.DataFrame:
    """Point-in-time view: per (isin, period_end, period_months, nature), the latest
    version broadcast on or before `when` (a date includes that whole day, IST).
    Ties on broadcast time go to the higher filing id."""
    cut = datetime.combine(when + timedelta(days=1), datetime.min.time()) if not isinstance(when, datetime) else when
    q = df.filter(pl.col("broadcast_at").is_not_null())
    q = q.filter(pl.col("broadcast_at") < cut) if not isinstance(when, datetime) else q.filter(pl.col("broadcast_at") <= cut)
    if quarters_only:
        q = q.filter(pl.col("period_months") == 3)
    key = [pl.coalesce("isin", pl.lit("sym:") + pl.col("symbol")).alias("_k"), "period_end", "period_months", "nature"]
    return (
        q.with_columns(_fid().alias("_f"), key[0])
        .sort(["broadcast_at", "_f", "filing_id", "is_reporting_period"])
        .unique(["_k", "period_end", "period_months", "nature"], keep="last", maintain_order=True)
        .drop("_f", "_k")
        .pipe(sort_rows)
    )


def latest(df: pl.DataFrame) -> pl.DataFrame:
    """Latest known version of every period: `as_of` the far future."""
    return as_of(df, date(9999, 12, 30))


def write(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".parquet.part")
    df.write_parquet(tmp, compression="zstd", row_group_size=5_000)
    tmp.replace(path)


def quality(facts: pl.DataFrame, filings: pl.DataFrame) -> dict[str, Any]:
    """Coverage and sanity counts for a build summary."""
    out: dict[str, Any] = {"filings": filings.height}
    for s, n in filings.group_by("status").len().sort("status").iter_rows():
        out[f"status:{s}"] = n
    for r, n in filings.filter(pl.col("status") == "parse_error").group_by("reason").len().sort("len", descending=True).iter_rows():
        out[f"parse_error:{r}"] = n
    if facts.is_empty():
        out["rows"] = 0
        return out
    rep = facts.filter(pl.col("is_reporting_period"))
    q = rep.filter(pl.col("period_months") == 3)
    lat = latest(q)
    cos = lat.select("isin", "symbol").unique()
    with_con = lat.filter(pl.col("nature") == "consolidated").select("isin").unique().height
    flags = facts.filter(pl.col("flags").is_not_null()).select(pl.col("flags").str.split(",")).explode("flags")
    out.update(
        {
            "rows": facts.height,
            "reporting_rows": rep.height,
            "ytd_rows": facts.height - rep.height,
            "companies": cos.height,
            "isin_null": facts["isin"].null_count(),
            "quarters": q["period_end"].n_unique(),
            "first_period": facts["period_end"].min(),
            "last_period": facts["period_end"].max(),
            "pct_companies_with_consolidated": round(100 * with_con / max(cos.height, 1), 1),
            "revision_rows": int(facts["is_revision"].sum()),
            "formats": dict(lat.group_by("format").len().sort("format").iter_rows()),
            "pat_null_reporting": rep["profit_after_tax"].null_count(),
            "eps_null_reporting": rep["basic_eps"].null_count(),
        }
    )
    for f, n in flags.group_by("flags").len().sort("len", descending=True).head(12).iter_rows():
        out[f"flag:{f}"] = n
    return out
