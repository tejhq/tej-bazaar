"""Point-in-time membership: walk back from a known list through dated events.

State at the anchor date is the constituent list. Undoing each event
effective after a target date gives the list at that date. Undoing an
inclusion of a non-member, or an exclusion of a member, is a consistency
violation and points at a missed or wrong event.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta

import polars as pl

from pipeline.indices.identity import Resolver

MEMBERSHIP_SCHEMA: dict[str, pl.DataType] = {
    "index": pl.Utf8,
    "isin": pl.Utf8,
    "isin_key": pl.Utf8,
    "symbol": pl.Utf8,
    "valid_from": pl.Date,
    "valid_to": pl.Date,
    "source": pl.Utf8,
}
VALIDATION_SCHEMA: dict[str, pl.DataType] = {
    "index": pl.Utf8,
    "snapshot_date": pl.Date,
    "matched": pl.Int64,
    "expected": pl.Int64,
    "note": pl.Utf8,
}


@dataclass(frozen=True)
class Event:
    effective: date
    index: str
    action: str
    key: str | None
    isin: str | None
    symbol: str
    name: str
    source: str


@dataclass
class Member:
    isin: str | None
    symbol: str
    source: str


@dataclass
class Timeline:
    index: str
    start: date
    segments: list[tuple[date, dict[str, Member]]]
    issues: list[str] = field(default_factory=list)
    unresolved: list[Event] = field(default_factory=list)
    violations: list[str] = field(default_factory=list)

    def at(self, d: date) -> dict[str, Member]:
        cur: dict[str, Member] = {}
        for s, st in self.segments:
            if s <= d:
                cur = st
            else:
                break
        return cur if d >= self.start else {}


def _group(events: list[Event]) -> dict[date, list[Event]]:
    g: dict[date, list[Event]] = defaultdict(list)
    for e in events:
        g[e.effective].append(e)
    return g


def _cancel_pairs(evs: list[Event]) -> list[Event]:
    """Drop an inclusion and exclusion of the same key on the same date (net zero)."""
    ins = {e.key for e in evs if e.action == "in" and e.key}
    outs = {e.key for e in evs if e.action == "out" and e.key}
    both = ins & outs
    seen: set[tuple[str | None, str]] = set()
    out = []
    for e in evs:
        if e.key in both:
            continue
        if e.key and (e.key, e.action) in seen:
            continue
        seen.add((e.key, e.action))
        out.append(e)
    return out


def walk(
    index: str,
    anchor: date,
    anchor_state: dict[str, Member],
    events: list[Event],
    since: date,
    resolver: Resolver,
    forward: list[Event] | None = None,
) -> Timeline:
    """Segments of constant membership from `since` through the last forward event."""
    tl = Timeline(index, since, [])
    state = dict(anchor_state)
    back: list[tuple[date, dict[str, Member]]] = []
    applied: list[Event] = []
    grouped = _group(events)
    for eff in sorted((d for d in grouped if since < d <= anchor), reverse=True):
        evs = grouped[eff]
        resolved = []
        for e in sorted(evs, key=lambda e: e.action):
            if e.key is None and e.name:
                pool = set(state) if e.action == "in" else None
                k = resolver.name(e.name, eff if e.action == "in" else eff - timedelta(days=1), pool)
                if k is None:
                    tl.unresolved.append(e)
                    continue
                isin, sym = resolver.symbol_on(k, eff)
                e = Event(e.effective, e.index, e.action, k, isin, sym or e.symbol, e.name, e.source)
            elif e.key is None:
                tl.unresolved.append(e)
                continue
            resolved.append(e)
        back.append((eff, dict(state)))
        for e in _cancel_pairs(resolved):
            if e.action == "in":
                if e.key in state:
                    del state[e.key]
                else:
                    tl.violations.append(f"{eff} undo-in of non-member {e.symbol or e.name} ({e.source})")
            else:
                if e.key in state:
                    tl.violations.append(f"{eff} undo-out of member {e.symbol or e.name} ({e.source})")
                else:
                    state[e.key] = Member(e.isin, e.symbol, "")
        applied.extend(resolved)
    segs = [(since, dict(state))] + list(reversed(back))
    _attach_sources(segs, applied)
    cur = dict(segs[-1][1]) if segs else {}
    for e in sorted(forward or [], key=lambda e: (e.effective, e.action == "in")):
        if e.effective <= anchor:
            continue
        if e.action == "out":
            if e.key not in cur:
                tl.violations.append(f"{e.effective} out of non-member {e.symbol} ({e.source})")
                continue
            cur = {k: v for k, v in cur.items() if k != e.key}
        else:
            if e.key in cur:
                continue
            cur = {**cur, e.key: Member(e.isin, e.symbol, e.source)}
        if segs and segs[-1][0] == e.effective:
            segs[-1] = (e.effective, cur)
        else:
            segs.append((e.effective, cur))
    tl.segments = segs
    return tl


def _attach_sources(segs: list[tuple[date, dict[str, Member]]], events: list[Event]) -> None:
    by = {(e.effective, e.key): e.source for e in events if e.action == "in" and e.key}
    for s, st in segs:
        for k, m in list(st.items()):
            if not m.source:
                st[k] = Member(m.isin, m.symbol, by.get((s, k), ""))


def intervals(tl: Timeline, anchor_source: str) -> list[dict]:
    """Collapse segments into (key, valid_from, valid_to) rows. valid_to None = still a member."""
    rows: list[dict] = []
    open_: dict[str, dict] = {}
    for s, st in tl.segments:
        for k in list(open_):
            if k not in st:
                r = open_.pop(k)
                r["valid_to"] = s - timedelta(days=1)
                rows.append(r)
        for k, m in st.items():
            if k not in open_:
                src = m.source or anchor_source
                open_[k] = {"index": tl.index, "isin_key": k, "isin": m.isin, "symbol": m.symbol, "valid_from": s, "valid_to": None, "source": src}
    rows.extend(open_.values())
    return rows


def split_symbols(rows: list[dict], resolver: Resolver, today: date) -> list[dict]:
    """Split each interval where the security's ISIN or symbol changed, per symbol history."""
    out = []
    first_day = min((x[0] for ivs in resolver.key_iv.values() for x in ivs), default=date.min)
    for r in rows:
        end = r["valid_to"] or today
        iv = sorted(resolver.key_iv.get(r["isin_key"], []))
        if iv and r["valid_from"] < iv[0][0] <= first_day + timedelta(days=7):
            iv[0] = (r["valid_from"], *iv[0][1:])
        cuts = [r["valid_from"]] + [a for a, _b, _i, _s in iv if r["valid_from"] < a <= end]
        pieces = []
        for c in cuts:
            cover = [x for x in iv if x[0] <= c]
            isin, sym = (cover[-1][2], cover[-1][3]) if cover else (r["isin"], r["symbol"])
            pieces.append((c, isin or r["isin"], sym or r["symbol"]))
        merged: list[list] = []
        for c, isin, sym in pieces:
            if merged and merged[-1][1] == isin and merged[-1][2] == sym:
                continue
            merged.append([c, isin, sym])
        for j, (c, isin, sym) in enumerate(merged):
            nxt = merged[j + 1][0] - timedelta(days=1) if j + 1 < len(merged) else r["valid_to"]
            out.append({**r, "isin": isin, "symbol": sym, "valid_from": c, "valid_to": nxt})
    return out


def union_rows(index: str, parts: list[list[dict]]) -> list[dict]:
    """Membership of a union index (NIFTY 100 = NIFTY 50 + NIFTY NEXT 50) from its parts."""
    far = date(9999, 12, 31)
    by: dict[str, list[dict]] = defaultdict(list)
    for rows in parts:
        for r in rows:
            by[r["isin_key"]].append(r)
    out = []
    for rs in by.values():
        rs.sort(key=lambda r: r["valid_from"])
        cur = None
        for r in rs:
            end = r["valid_to"] or far
            if cur and (cur["_end"] == far or r["valid_from"] <= cur["_end"] + timedelta(days=1)):
                cur["_end"] = max(cur["_end"], end)
                continue
            if cur:
                out.append(cur)
            cur = {**r, "index": index, "_end": end}
        if cur:
            out.append(cur)
    for r in out:
        end = r.pop("_end")
        r["valid_to"] = None if end == far else end
    return out


def composite_extras(index: str, union: list[dict], events: list[Event], current: set[str], resolver: Resolver) -> list[dict]:
    """Spans the composite's own releases hold a security that is in none of its parts.

    NSE can keep a security in a composite outside every part: NIFTY 100 held Tata
    Motors DVR while it was in neither NIFTY 50 nor NIFTY NEXT 50. An inclusion and
    the next exclusion of the same security give the span; an inclusion never
    excluded counts only if the composite's current list still has the security.
    """
    by: dict[str, list[Event]] = defaultdict(list)
    for e in events:
        k = e.key
        if k is None and e.name:
            k = resolver.name(e.name, e.effective if e.action == "in" else e.effective - timedelta(days=1))
        if k:
            by[k].append(e)
    cover: dict[str, list[tuple[date, date | None]]] = defaultdict(list)
    for r in union:
        cover[r["isin_key"]].append((r["valid_from"], r["valid_to"]))

    def outside(k: str, a: date, b: date | None) -> bool:
        return not any(f <= a and (t is None or (b is not None and t >= b)) for f, t in cover[k])

    out = []
    for k, evs in by.items():
        evs = sorted((x for g in _group(evs).values() for x in _cancel_pairs(g)), key=lambda e: e.effective)
        for i, e in enumerate(evs):
            if e.action != "in":
                continue
            nxt = evs[i + 1] if i + 1 < len(evs) else None
            if nxt is not None and nxt.action != "out":
                continue
            if nxt is None and k not in current:
                continue
            end = nxt.effective - timedelta(days=1) if nxt else None
            if end is not None and end < e.effective or not outside(k, e.effective, end):
                continue
            isin, sym = resolver.symbol_on(k, e.effective)
            out.append({"index": index, "isin_key": k, "isin": e.isin or isin, "symbol": e.symbol or sym or "",
                        "valid_from": e.effective, "valid_to": end, "source": e.source})
    return out


def frame(rows: list[dict]) -> pl.DataFrame:
    cols = list(MEMBERSHIP_SCHEMA)
    return pl.DataFrame([{c: r.get(c) for c in cols} for r in rows], schema=MEMBERSHIP_SCHEMA).sort(
        ["index", "valid_from", "symbol"]
    )
