"""NSE shareholding listing records to tidy rows, one per filing."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from pipeline.shareholding import fetch

NULLS = {"", "-", "NA", "N.A.", "NIL", "NULL", "NONE"}


def _text(v: Any) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return None if s.upper() in NULLS else s


def _num(v: Any) -> float | None:
    s = _text(v)
    if s is None:
        return None
    try:
        return float(s.replace(",", ""))
    except ValueError:
        return None


def _date(v: Any) -> date | None:
    s = _text(v)
    if s is None:
        return None
    for fmt in ("%d-%b-%Y", "%d-%m-%Y"):
        try:
            return datetime.strptime(s.title(), fmt).date()
        except ValueError:
            pass
    return None


def _ts(v: Any) -> datetime | None:
    s = _text(v)
    if s is None:
        return None
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d-%b-%Y"):
        try:
            return datetime.strptime(s.title(), fmt)
        except ValueError:
            pass
    return None


def _xbrl(v: Any) -> str | None:
    s = _text(v)
    if s is None or not s.lower().endswith(".xml"):
        return None
    return s


def _revised(r: dict[str, Any]) -> bool:
    flag = (_text(r.get("revisedData")) or "").upper()
    status = (_text(r.get("revisedStatus")) or "").upper()
    return flag in {"Y", "YES", "REVISED"} or status == "REVISED"


def is_quarter_end(d: date | None) -> bool | None:
    if d is None:
        return None
    return (d.month, d.day) in {(3, 31), (6, 30), (9, 30), (12, 31)}


def row(r: dict[str, Any], source: str, symbol: str | None = None) -> dict[str, Any]:
    period = _date(r.get("date"))
    return {
        "symbol": _text(r.get("symbol")) or symbol,
        "isin": None,
        "isin_reported": _text(r.get("isin")),
        "company": _text(r.get("name")),
        "period_end": period,
        "is_quarter_end": is_quarter_end(period),
        "broadcast_at": _ts(r.get("broadcastDate")),
        "submitted_on": _date(r.get("submissionDate")),
        "promoter_pct": _num(r.get("pr_and_prgrp")),
        "public_pct": _num(r.get("public_val")),
        "dr_pct": _num(r.get("underlyingDrs")),
        "employee_trust_pct": _num(r.get("employeeTrusts")),
        "is_revised": _revised(r),
        "revised_on": _date(r.get("revisionDate")) or _date(r.get("revisedDate")),
        "revision_remark": _text(r.get("revisionRemark")) or _text(r.get("revisedRemark")),
        "record_id": _text(r.get("recordId")),
        "xbrl_url": _xbrl(r.get("xbrl")),
        "source": source,
    }


def rows(records: list[dict[str, Any]], source: str, symbol: str | None = None) -> list[dict[str, Any]]:
    return [row(r, source, symbol) for r in records if isinstance(r, dict)]


def parse_symbol_file(path: Path) -> list[dict[str, Any]]:
    sym = fetch.symbol_of(path)
    url = fetch.SYMBOL_URL.format(sym=path.stem)
    return rows(json.loads(path.read_bytes()), url, sym)


def parse_range_file(path: Path) -> list[dict[str, Any]]:
    a, b = path.stem.split("_")
    s, e = datetime.strptime(a, "%Y%m%d"), datetime.strptime(b, "%Y%m%d")
    url = fetch.RANGE_URL.format(f=f"{s:%d-%m-%Y}", t=f"{e:%d-%m-%Y}")
    return rows(json.loads(path.read_bytes()), url)


def parse_raw(raw: Path) -> list[dict[str, Any]]:
    """Range windows first, then per-symbol files, so the per-symbol copy wins ties."""
    out: list[dict[str, Any]] = []
    for p in sorted((raw / "range").glob("*.json")):
        out += parse_range_file(p)
    for p in sorted((raw / "symbol").glob("*.json")):
        out += parse_symbol_file(p)
    return out
