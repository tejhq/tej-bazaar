"""Manual fixes for known errors in releases, parsing or identity."""

from __future__ import annotations

import csv
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

from pipeline.indices.identity import Resolver, norm_name
from pipeline.indices.parse_release import ReleaseEvent

FIXES_PATH = Path(__file__).with_name("fixes.csv")
FIELDS = ["kind", "index", "action", "symbol", "name", "isin", "release", "effective", "new_effective", "note"]


@dataclass(frozen=True)
class Fix:
    kind: str
    index: str
    action: str
    symbol: str
    name: str
    isin: str
    release: str
    effective: date | None
    new_effective: date | None
    note: str


def _date(s: str | None) -> date | None:
    return date.fromisoformat(s) if s else None


def load_fixes(path: Path = FIXES_PATH) -> list[Fix]:
    if not path.exists():
        return []
    lines = [x for x in path.read_text().splitlines() if x.strip() and not x.lstrip().startswith("#")]
    out = []
    for r in csv.DictReader(lines):
        out.append(Fix(r["kind"], r.get("index") or "", r.get("action") or "", (r.get("symbol") or "").upper(),
                       r.get("name") or "", r.get("isin") or "", r.get("release") or "", _date(r.get("effective")), _date(r.get("new_effective")), r.get("note") or ""))
    return out


def _hits(f: Fix, e: ReleaseEvent) -> bool:
    return (
        (not f.index or f.index == e.index)
        and (not f.action or f.action == e.action)
        and (not f.release or f.release == e.release)
        and (not f.symbol or f.symbol == e.symbol)
        and (not f.name or norm_name(f.name) == norm_name(e.name))
        and (f.effective is None or f.effective == e.effective)
    )


def apply_event_fixes(events: list[ReleaseEvent], fixes: list[Fix]) -> list[ReleaseEvent]:
    out = []
    for e in events:
        keep = True
        for f in fixes:
            if f.kind == "drop" and _hits(f, e):
                keep = False
            elif f.kind == "shift" and _hits(f, e) and f.new_effective:
                e = replace(e, effective=f.new_effective)
        if keep:
            out.append(e)
    for f in fixes:
        if f.kind == "add" and f.effective:
            out.append(ReleaseEvent(f.release or "manual", None, f.effective, f.index, f.action, f.symbol, f.name, "manual", f.note))
    return out


def apply_identity_fixes(resolver: Resolver, fixes: list[Fix]) -> None:
    for f in fixes:
        if f.kind == "symbol" and f.symbol and f.isin:
            resolver.fix_symbol(f.symbol, f.isin, f.effective or date(1990, 1, 1), f.new_effective or date(9999, 12, 31))
        elif f.kind == "name" and f.name and f.isin:
            resolver.fixed_names[norm_name(f.name)] = f.isin[:9]
            resolver.isin_of_key.setdefault(f.isin[:9], f.isin)
            resolver.add_name(f.name, f.isin[:9])
            if f.symbol:
                resolver.fix_symbol(f.symbol, f.isin, f.effective or date(1990, 1, 1), f.new_effective or date(9999, 12, 31))
