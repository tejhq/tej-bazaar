"""NSE Integrated Filing listing records to one tidy dict per filing."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

from pipeline.results import fetch
from pipeline.shareholding.parse import _text

FORMAT_TOKENS = (
    ("NBFC", "nbfc"),
    ("BANKING", "bank"),
    ("NONINDAS", "nonindas"),
    ("INDAS", "indas"),
)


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


def _date(v: Any) -> date | None:
    t = _ts(v)
    return t.date() if t else None


def format_of(url: str | None) -> str | None:
    """Taxonomy family from the XBRL file name: indas, bank, nbfc, nonindas, insurer."""
    if not url:
        return None
    if fetch.is_insurer(url):
        return "insurer"
    name = "_" + fetch.xbrl_name(url).upper()
    for tok, fmt in FORMAT_TOKENS:
        if f"_{tok}_" in name:
            return fmt
    return "other"


def nature_of(v: Any) -> str | None:
    s = (_text(v) or "").lower()
    if s.startswith(("standalone", "non-consolidated")):
        return "standalone"
    if s.startswith("consolidated"):
        return "consolidated"
    return None


def audited_of(v: Any) -> bool | None:
    s = (_text(v) or "").lower().replace("-", "").replace(" ", "")
    if s == "audited":
        return True
    if s == "unaudited":
        return False
    return None


def row(r: dict[str, Any], source: str) -> dict[str, Any]:
    xbrl = _text(r.get("xbrl"))
    if xbrl and not xbrl.lower().endswith(".xml"):
        xbrl = None
    created = _ts(r.get("creation_Date"))
    broadcast = _ts(r.get("broadcast_Date"))
    sub = _text(r.get("type_Sub"))
    return {
        "filing_id": _text(r.get("seq_Id")),
        "symbol": _text(r.get("symbol")),
        "company": _text(r.get("cmName")) or _text(r.get("smName")),
        "quarter_end": _date(r.get("qe_Date")),
        "nature": nature_of(r.get("consolidated")),
        "audited": audited_of(r.get("audited")),
        "type_sub": sub,
        "is_revision": (sub or "").lower().startswith("revis"),
        "broadcast_at": broadcast or created,
        "broadcast_src": "broadcast" if broadcast else ("created" if created else None),
        "created_at": created,
        "revised_at": _ts(r.get("revised_Date")),
        "revision_remark": _text(r.get("revision_Remark")),
        "format": format_of(xbrl),
        "xbrl_url": xbrl,
        "listing_source": source,
    }


def read_file(path: Path) -> list[dict[str, Any]]:
    data = json.loads(path.read_bytes())
    if isinstance(data, dict):
        data = data.get("data") or []
    kind = path.parent.name
    return [row(r, f"{kind}:{path.stem}") for r in data if isinstance(r, dict)]


def read_raw(raw: Path) -> list[dict[str, Any]]:
    """Every cached listing record, deduped on filing id (per-symbol copy wins)."""
    out: dict[str, dict[str, Any]] = {}
    for sub in ("range", "symbol"):
        for p in sorted((raw / sub).glob("*.json")):
            for r in read_file(p):
                if r["filing_id"]:
                    out[r["filing_id"]] = r
    return list(out.values())
