"""Backfill: releases plus the earliest snapshot into point-in-time membership, then validate."""

from __future__ import annotations

import csv
import io
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from pipeline.indices.catalog import BY_NAME, INDICES
from pipeline.indices.fetch import PoliteFetcher
from pipeline.indices.fixes import apply_event_fixes, apply_identity_fixes, load_fixes
from pipeline.indices.identity import Resolver, load_history, norm_name
from pipeline.indices.membership import EVENTS_SCHEMA
from pipeline.indices.parse_release import ReleaseEvent, parse_release
from pipeline.indices.reconstruct import (
    VALIDATION_SCHEMA,
    Event,
    Member,
    Timeline,
    composite_extras,
    frame,
    intervals,
    split_symbols,
    union_rows,
    walk,
)
from pipeline.indices.releases import (
    Release,
    fetch_index_page,
    parse_release_index,
    release_texts,
    select_equity,
)
from pipeline.indices.snapshot import (
    diff_snapshots,
    isin_key,
    parse_constituents,
    read_snapshot,
    snapshot_dates,
)

EQUITY_L_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
SUPERSEDE_DAYS = 60


@dataclass
class BuildResult:
    membership: pl.DataFrame
    validation: pl.DataFrame
    events: pl.DataFrame
    timelines: dict[str, Timeline]
    report: list[str] = field(default_factory=list)


def supersede(events: list[ReleaseEvent]) -> list[ReleaseEvent]:
    """A later release that restates a change with a new date within SUPERSEDE_DAYS replaces the earlier one."""
    order = sorted(events, key=lambda e: (e.release_date or date.min, e.release))
    last: dict[tuple, int] = {}
    drop: set[int] = set()
    for i, e in enumerate(order):
        if e.action not in ("in", "out") or e.effective is None:
            continue
        k = (e.index, e.action, e.symbol or norm_name(e.name))
        j = last.get(k)
        if j is not None and order[j].release != e.release and abs((order[j].effective - e.effective).days) <= SUPERSEDE_DAYS:
            drop.add(j)
        last[k] = i
    return [e for i, e in enumerate(order) if i not in drop]


def apply_revocations(events: list[ReleaseEvent]) -> list[ReleaseEvent]:
    """`revoke-in` / `revoke-out` rows cancel the matching earlier announcement."""
    revokes = [e for e in events if e.action.startswith("revoke-")]
    drop = set()
    for r in revokes:
        act = r.action.split("-", 1)[1]
        for i, e in enumerate(events):
            if (
                e.action == act and e.index == r.index and e.symbol == r.symbol and e.release != r.release
                and (e.release_date or date.min) <= (r.release_date or date.max)
                and e.effective and r.effective and abs((e.effective - r.effective).days) <= SUPERSEDE_DAYS
            ):
                drop.add(i)
    return [e for i, e in enumerate(events) if i not in drop and not e.action.startswith("revoke-")]


def equity_master(fetcher: PoliteFetcher | None, raw: Path) -> list[dict[str, str]]:
    p = raw / "ref" / "EQUITY_L.csv"
    if not p.exists() and fetcher is not None:
        fetcher.cached(EQUITY_L_URL, p)
    if not p.exists():
        return []
    rows = list(csv.DictReader(io.StringIO(p.read_text(errors="replace"))))
    return [{k.strip().upper(): (v or "").strip() for k, v in r.items() if k} for r in rows]


def build_resolver(history: pl.DataFrame, master: list[dict[str, str]], snapshots: list[pl.DataFrame], names: pl.DataFrame | None) -> Resolver:
    res = Resolver.from_symbol_history(history)
    today = date.today()
    for r in master:
        if r.get("ISIN NUMBER"):
            res.add_pair(r.get("SYMBOL", ""), r["ISIN NUMBER"], today, r.get("NAME OF COMPANY", ""))
    for s in snapshots:
        for r in s.iter_rows(named=True):
            res.add_pair(r["symbol"], r["isin"], r["date"], r["company"])
    if names is not None:
        for r in names.iter_rows(named=True):
            k = isin_key(r["isin"])
            if k and r["name"]:
                res.add_name(r["name"], k)
    return res


def learn_names(res: Resolver, events: list[ReleaseEvent]) -> None:
    for e in events:
        if e.symbol and e.name and e.effective and e.action in ("in", "out"):
            i = res.symbol(e.symbol, e.effective)
            if i:
                res.add_name(e.name, i[:9])


def resolve_events(events: list[ReleaseEvent], res: Resolver) -> tuple[list[Event], list[str]]:
    alias = {e.symbol: e.name for e in events if e.action == "alias"}
    out, issues = [], []
    for e in events:
        if e.action not in ("in", "out") or e.effective is None or e.index == "*":
            if e.action in ("in", "out") and e.effective is None:
                issues.append(f"no effective date: {e.release} {e.index} {e.action} {e.symbol or e.name}")
            continue
        src = f"release:{e.release}.pdf" if e.kind != "manual" else "manual"
        if not e.symbol:
            out.append(Event(e.effective, e.index, e.action, None, None, "", e.name, src))
            continue
        sym = alias.get(e.symbol, e.symbol)
        on = e.effective - timedelta(days=1) if e.action == "out" else e.effective
        isin = res.symbol(sym, on)
        if isin is None and sym != e.symbol:
            isin = res.symbol(sym, on + timedelta(days=60))
        if isin is None and e.name:
            k = res.name(e.name, on + timedelta(days=60) if e.symbol.startswith("DUMMY") else on)
            isin = res.isin_of_key.get(k) if k else None
        if isin is None:
            issues.append(f"unresolved symbol: {e.release} {e.index} {e.action} {e.symbol} {e.name}")
            out.append(Event(e.effective, e.index, e.action, None, None, e.symbol, e.name, src))
            continue
        out.append(Event(e.effective, e.index, e.action, isin[:9], isin, e.symbol, e.name, src))
    return out, issues


def anchor_state(snap: pl.DataFrame, index: str) -> dict[str, Member]:
    return {r["isin_key"]: Member(r["isin"], r["symbol"], "") for r in snap.filter(pl.col("index") == index).iter_rows(named=True)}


def forward_events(snaps: pl.DataFrame, releases: list[Event]) -> list[Event]:
    """Snapshot diffs after each index's first snapshot, dated by a matching release where one exists.

    Each snapshot is diffed against the latest earlier list of the same index, so a
    day an index failed to fetch does not hide a change.
    """
    out = []
    rel = defaultdict(list)
    for e in releases:
        if e.key:
            rel[(e.index, e.key, e.action)].append(e)
    dates = sorted(set(snaps["date"]))
    for b in dates[1:]:
        before = snaps.filter(pl.col("date") < b)
        prev = before.filter(pl.col("date") == pl.col("date").max().over("index"))
        ch, _suspect = diff_snapshots(prev, snaps.filter(pl.col("date") == b))
        for c in ch.iter_rows(named=True):
            a = c["prev_snapshot"]
            hits = [e for e in rel[(c["index"], c["isin_key"], c["action"])] if a - timedelta(days=10) <= e.effective <= b + timedelta(days=5)]
            if hits:
                h = max(hits, key=lambda e: e.effective)
                out.append(Event(h.effective, c["index"], c["action"], c["isin_key"], c["isin"], c["symbol"], "", h.source))
            else:
                out.append(Event(b, c["index"], c["action"], c["isin_key"], c["isin"], c["symbol"], "", f"snapshot:{b.isoformat()}"))
    return out


def validate(index: str, tl: Timeline, captures: list[tuple[date, Path]], names: dict[str, str]) -> list[dict]:
    rows = []
    for d, p in captures:
        body = p.read_bytes()
        try:
            snap = {isin_key(r["isin"]): r["symbol"] for r in parse_constituents(body, skip_dummies=True)}
        except ValueError:
            continue
        if d < tl.start:
            continue
        dummies = sum(1 for line in body.decode("utf-8", "replace").splitlines() if ",DUMMY" in line.upper())
        rec = tl.at(d)
        hit = set(snap) & set(rec)
        miss = sorted(snap[k] for k in set(snap) - set(rec))
        extra = sorted(rec[k].symbol or names.get(k, k) for k in set(rec) - set(snap))
        paired = min(dummies, len(extra))
        note = f"wayback; reconstructed {len(rec)}"
        if miss:
            note += f"; missing {','.join(miss)}"
        if extra:
            note += f"; extra {','.join(extra)}"
        if dummies:
            note += f"; {dummies} DUMMY rows (no ISIN), {paired} extra taken as their listed entities"
        rows.append({"index": index, "snapshot_date": d, "matched": len(hit) + paired,
                     "expected": len(snap) + dummies + len(extra) - paired, "note": note})
    return rows


def size_issues(tl: Timeline, end: date, res: Resolver) -> list[str]:
    spec = BY_NAME.get(tl.index)
    if not spec or not spec.nominal:
        return []
    lo, hi = spec.nominal
    out = []
    for i, (s, st) in enumerate(tl.segments):
        e = tl.segments[i + 1][0] - timedelta(days=1) if i + 1 < len(tl.segments) else end
        dummies = sum(1 for k in st if res.key_iv.get(k) and min(x[0] for x in res.key_iv[k]) > s)
        if not lo <= len(st) <= hi + dummies and (e - s).days >= 0:
            out.append(f"{s}..{e}: {len(st)} members")
    return out


def trading_issues(rows: list[dict], res: Resolver, end: date) -> list[str]:
    """Memberships of a security that never traded during the interval, a sign of a wrong identity."""
    out = []
    for r in rows:
        iv = res.key_iv.get(r["isin_key"], []) + [(a, min(b, end), i, s) for a, b, i, s in res.fixed_key_symbol.get(r["isin_key"], ())]
        if not iv:
            continue
        a, b = r["valid_from"], r["valid_to"] or end
        first, last = min(x[0] for x in iv), max(x[1] for x in iv)
        if b < first - timedelta(days=90) or a > last + timedelta(days=30):
            out.append(f"{r['symbol']} {a}..{r['valid_to']} but trades {first}..{last}")
    return out


def build(
    *,
    since: date,
    out_dir: Path,
    raw_dir: Path,
    history_path: Path,
    fetcher: PoliteFetcher | None,
    captures: dict[str, list[tuple[date, Path]]] | None = None,
    names: pl.DataFrame | None = None,
    indices: tuple[str, ...] | None = None,
    refresh_index: bool = False,
    fixes: list | None = None,
    log=print,
) -> BuildResult:
    dates = snapshot_dates(out_dir)
    if not dates:
        raise ValueError(f"no snapshot under {out_dir / 'indices' / 'snapshots'}; run indices-snapshot first")
    snaps = pl.concat([read_snapshot(out_dir, d) for d in dates])
    first_seen = dict(snaps.group_by("index").agg(pl.col("date").min()).iter_rows())
    anchor = dates[0]
    anchor_snap = snaps.filter(pl.col("date") == pl.col("index").replace_strict(first_seen, return_dtype=pl.Date))
    latest_snap = read_snapshot(out_dir, dates[-1])
    fixes = load_fixes() if fixes is None else fixes
    rel_raw = raw_dir / "releases"
    if fetcher is None and not (rel_raw / "press-release.html").exists():
        raise ValueError("no cached press-release index and no network")
    page = fetch_index_page(fetcher, rel_raw, refresh=refresh_index) if fetcher else (rel_raw / "press-release.html").read_text(errors="replace")
    releases = select_equity(parse_release_index(page), since - timedelta(days=200))
    texts = release_texts(releases, fetcher, rel_raw, log=log) if fetcher else _cached_texts(releases, rel_raw)
    by_stem: dict[str, Release] = {r.stem: r for r in releases}
    parsed: list[ReleaseEvent] = []
    for stem, text in texts.items():
        r = by_stem[stem]
        parsed += parse_release(text, r.title, stem, r.date)
    parsed = apply_event_fixes(parsed, fixes)
    parsed = supersede(apply_revocations(parsed))
    master = equity_master(fetcher, raw_dir)
    res = build_resolver(load_history(history_path), master, [anchor_snap, latest_snap], names)
    apply_identity_fixes(res, fixes)
    learn_names(res, parsed)
    events, issues = resolve_events([e for e in parsed if (e.effective or e.release_date or since) > since], res)
    report = [f"first snapshot {anchor}, latest snapshot {dates[-1]}, {len(texts)} releases, {len(parsed)} parsed events"]
    report += issues
    fwd = forward_events(snaps, events)
    names_by_key = {k: sorted(v)[0] for k, v in res.key_names.items()}
    targets = [s for s in INDICES if (indices is None or s.name in indices) and not s.derived_from]
    tls: dict[str, Timeline] = {}
    unsplit: dict[str, list[dict]] = {}
    val_rows: list[dict] = []
    end = dates[-1]
    for spec in targets:
        st = anchor_state(anchor_snap, spec.name)
        if not st:
            report.append(f"{spec.name}: in no snapshot, skipped")
            continue
        start = max(since, spec.launched) if spec.launched else since
        evs = [e for e in events if e.index == spec.name]
        a = first_seen[spec.name]
        tl = walk(spec.name, a, st, evs, start, res, [e for e in fwd if e.index == spec.name])
        tls[spec.name] = tl
        unsplit[spec.name] = intervals(tl, f"snapshot:{a.isoformat()}")
        sz = size_issues(tl, end, res)
        nt = trading_issues(unsplit[spec.name], res, end)
        report.append(f"{spec.name}: {len(evs)} events, {len(tl.unresolved)} unresolved, {len(tl.violations)} violations, {len(sz)} off-size segments, {len(nt)} not trading")
        report += [f"  unresolved {e.effective} {e.action} {e.symbol or e.name} ({e.source})" for e in tl.unresolved]
        report += [f"  violation {v}" for v in tl.violations]
        report += [f"  size {s}" for s in sz]
        report += [f"  not trading {s}" for s in nt]
        val_rows += validate(spec.name, tl, (captures or {}).get(spec.name, []), names_by_key)
    for spec in INDICES:
        if spec.derived_from and all(p in unsplit for p in spec.derived_from) and (indices is None or spec.name in indices):
            parts = union_rows(spec.name, [unsplit[p] for p in spec.derived_from])
            current = set(latest_snap.filter(pl.col("index") == spec.name)["isin_key"])
            extra = composite_extras(spec.name, parts, [e for e in events if e.index == spec.name], current, res)
            unsplit[spec.name] = union_rows(spec.name, [parts, extra])
            tls[spec.name] = _timeline_from_rows(spec.name, unsplit[spec.name], since)
            sz = size_issues(tls[spec.name], end, res)
            report.append(f"{spec.name}: derived from {' + '.join(spec.derived_from)}, {len(extra)} spans outside them, {len(sz)} off-size segments")
            report += [f"  outside parts {r['symbol']} {r['valid_from']}..{r['valid_to']} ({r['source']})" for r in extra]
            report += [f"  size {s}" for s in sz]
            val_rows += validate(spec.name, tls[spec.name], (captures or {}).get(spec.name, []), names_by_key)
            st = anchor_state(anchor_snap, spec.name)
            if st:
                a = first_seen[spec.name]
                rec = tls[spec.name].at(a)
                val_rows.append({"index": spec.name, "snapshot_date": a, "matched": len(set(st) & set(rec)), "expected": len(set(st) | set(rec)),
                                 "note": f"derived from {' + '.join(spec.derived_from)} vs its own constituent list"})
    rows = [r for rs in unsplit.values() for r in rs]
    membership = frame(split_symbols(rows, res, end))
    validation = pl.DataFrame(val_rows, schema=VALIDATION_SCHEMA).sort(["index", "snapshot_date"]) if val_rows else pl.DataFrame(schema=VALIDATION_SCHEMA)
    ev_df = pl.DataFrame(
        [{"effective": e.effective, "index": e.index, "action": e.action, "isin": e.isin, "isin_key": e.key,
          "symbol": e.symbol, "name": e.name, "source": e.source} for e in events],
        schema=EVENTS_SCHEMA,
    ).sort(["effective", "index", "action", "symbol"])
    return BuildResult(membership, validation, ev_df, tls, report)


def _timeline_from_rows(index: str, rows: list[dict], since: date) -> Timeline:
    cuts = sorted({since} | {r["valid_from"] for r in rows} | {r["valid_to"] + timedelta(days=1) for r in rows if r["valid_to"]})
    segs = []
    for c in cuts:
        st = {r["isin_key"]: Member(r["isin"], r["symbol"], r["source"]) for r in rows
              if r["valid_from"] <= c and (r["valid_to"] is None or r["valid_to"] >= c)}
        segs.append((c, st))
    return Timeline(index, since, segs)


def _cached_texts(releases: list[Release], raw: Path) -> dict[str, str]:
    out = {}
    for r in releases:
        t = raw / "txt" / f"{r.stem}.txt"
        if t.exists():
            out[r.stem] = t.read_text(errors="replace")
    return out
