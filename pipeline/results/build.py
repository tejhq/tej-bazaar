"""Turn cached listings plus the XBRL archive into the two output parquets."""

from __future__ import annotations

import os
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import polars as pl

from pipeline.results import fetch, legacy, listing, parse, store


@dataclass
class BuildResult:
    facts: pl.DataFrame
    filings: pl.DataFrame
    rows_before: int
    parsed: int


def _isin_reported(filed: str | None, listed: str | None) -> str | None:
    """The ISIN as filed; the listing's own value when the file has none that looks like one."""
    filed = (filed or "").strip().upper() or None
    if listed and not (filed and store.ISIN_RE.match(filed)):
        return listed
    return filed


def _same(a: dict[str, Any], b: dict[str, Any]) -> bool:
    keys = [f for f in ("revenue_from_operations", "interest_earned", "total_income", "profit_after_tax") if a.get(f) and b.get(f)]
    return len(keys) > 1 and all(a[f] == b[f] for f in keys)


def parse_file(filing_id: str, path: Path, listed: list | None = None, isin_listed: str | None = None) -> tuple[str, list[dict[str, Any]], str | None]:
    """(filing_id, period rows, error reason or None) for one archived XBRL."""
    try:
        res = parse.parse(fetch.read_zst(path), listed)
    except parse.ParseError as e:
        return filing_id, [], e.reason
    except Exception as e:
        return filing_id, [], f"error:{type(e).__name__}"
    fmt = parse.detect_format(res)
    rows = []
    for p in res.periods:
        flags = set(res.flags) | set(parse.sanity_flags(p.values)) | set(parse.bank_total_flags(p) if fmt == "bank" else [])
        if any(q.months != p.months and _same(p.values, q.values) for q in res.periods):
            flags.add("quarter_equals_ytd")
        nature = (res.meta.get("nature") or "").lower() or None
        rows.append(
            {
                "filing_id": filing_id,
                "isin_xbrl": _isin_reported(res.meta.get("isin"), isin_listed),
                "symbol_xbrl": res.meta.get("symbol"),
                "nature_xbrl": nature if nature in ("standalone", "consolidated") else None,
                "format_xbrl": fmt,
                "period_start": p.start,
                "period_end": p.end,
                "period_months": p.months,
                "is_reporting_period": p is res.reporting,
                "period_audited": p.audited,
                "currency": res.meta.get("currency"),
                "level_of_rounding": res.meta.get("level_of_rounding"),
                **p.values,
                "flags": ",".join(sorted(flags)) or None,
                "parser_version": store.PARSER_VERSION,
            }
        )
    if "profit_after_tax" not in res.reporting.values:
        return filing_id, rows, "no_profit_after_tax"
    return filing_id, rows, None


Job = tuple[str, Path, list | None, str | None]


def _parse_all(jobs: list[Job], workers: int, progress: Callable[[str], None] | None) -> list[tuple[str, list, str | None]]:
    if workers <= 1 or len(jobs) < 50:
        return [parse_file(*j) for j in jobs]
    out = []
    with ProcessPoolExecutor(max_workers=workers) as ex:
        for i, r in enumerate(ex.map(parse_file, *zip(*jobs, strict=True), chunksize=32), 1):
            out.append(r)
            if progress and i % 2000 == 0:
                progress(f"parsed {i}/{len(jobs)}")
    return out


def run(
    raw: Path,
    out_root: Path,
    hist: pl.DataFrame,
    current: dict[str, str] | None = None,
    *,
    reparse: bool = False,
    workers: int | None = None,
    legacy_raw: Path | None = None,
    progress: Callable[[str], None] | None = None,
) -> BuildResult:
    """Upsert both output files from the Integrated Filing cache and, when given, the legacy one."""
    fpath, opath = store.filings_path(out_root), store.out_path(out_root)
    old_filings = store.read(fpath, store.FILING_SCHEMA)
    old_facts = store.read(opath, store.SCHEMA)
    old_parsed = facts_to_parsed(old_facts)
    done = set() if reparse else set(
        old_filings.filter((pl.col("status") == "ok") & (pl.col("filing_id").is_in(old_parsed["filing_id"].unique().implode())))["filing_id"].to_list()
    )
    prev = {r["filing_id"]: r for r in old_filings.select("filing_id", "n_periods", "fetched_at").iter_rows(named=True)}
    have = fetch.archived(raw)
    listed = listing.read_raw(raw)
    if legacy_raw is not None and legacy_raw.exists():
        have |= fetch.archived(legacy_raw)
        listed += legacy.read_raw(legacy_raw)
    jobs: list[Job] = []
    rows: dict[str, dict[str, Any]] = {}
    for f in listed:
        fid = f["filing_id"]
        rec = {**f, "status": None, "reason": None, "n_periods": None, "fetched_at": None}
        rows[fid] = rec
        if f["format"] == "insurer":
            rec["status"] = "skipped_insurer"
        elif not f["xbrl_url"]:
            rec["status"] = "no_xbrl"
        elif fid in done:
            old = prev[fid]
            rec.update(status="ok", n_periods=old["n_periods"], fetched_at=old["fetched_at"])
        else:
            path = have.get(fetch.xbrl_name(f["xbrl_url"]))
            if path is None:
                rec["status"] = "not_downloaded"
            else:
                rec["fetched_at"] = datetime.fromtimestamp(path.stat().st_mtime)
                jobs.append((fid, path, f.get("listed"), f.get("isin_listed")))
    if progress:
        progress(f"{len(listed)} listed, {len(done)} already built, {len(jobs)} to parse")
    new_rows: list[dict[str, Any]] = []
    for fid, prow, err in _parse_all(jobs, workers or max(1, (os.cpu_count() or 2) - 1), progress):
        rec = rows[fid]
        if err and not prow:
            rec.update(status="parse_error", reason=err)
            continue
        rec.update(status="ok", reason=err, n_periods=len(prow))
        new_rows += prow
    new_filings = store.frame(list(rows.values()), store.FILING_SCHEMA)
    upd = new_filings.filter(~((pl.col("status") == "not_downloaded") & pl.col("filing_id").is_in(list(prev))))
    filings = store.merge_filings(old_filings, upd)
    parsed = store.merge_parsed(old_parsed, store.frame(new_rows, store.PARSED_SCHEMA))
    facts = store.assemble(parsed, filings, hist, current)
    filings = store.rename_filings(filings, facts)
    store.write(filings, fpath)
    store.write(facts, opath)
    return BuildResult(facts=facts, filings=filings, rows_before=old_facts.height, parsed=len(jobs))


def facts_to_parsed(facts: pl.DataFrame) -> pl.DataFrame:
    """Recover the parse-side columns from a published facts file (CI has no archive)."""
    if facts.is_empty():
        return pl.DataFrame(schema=store.PARSED_SCHEMA)
    return facts.with_columns(
        pl.col("isin_reported").alias("isin_xbrl"),
        pl.col("symbol").alias("symbol_xbrl"),
        pl.col("nature").alias("nature_xbrl"),
        pl.col("format").alias("format_xbrl"),
        pl.col("audited").alias("period_audited"),
    ).select(list(store.PARSED_SCHEMA))
