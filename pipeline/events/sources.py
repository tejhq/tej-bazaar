"""NSE endpoints per dataset, date windows, raw caching and collection into frames.

Raw responses land under `<raw>/<dataset>/<source>/` and are reused on rerun.
A window that ended less than SETTLE_DAYS ago is refetched unless its file
was written within the last FRESH_HOURS, so late filings and revisions land.
"""

from __future__ import annotations

import contextlib
import json
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

from pipeline.events import parse, store, xbrl
from pipeline.events.client import (
    NseBlockedError,
    NseClient,
    NseFetchError,
    NseNotFoundError,
    cached_get,
)

API = "https://www.nseindia.com/api"
ARCHIVES = "https://nsearchives.nseindia.com"
DEALS_HIST = API + "/historicalOR/bulk-block-short-deals?optionType={kind}_deals&from={f}&to={t}&csv=true"
DEALS_LATEST = ARCHIVES + "/content/equities/{kind}.csv"
PIT_LEGACY = API + "/corporates-pit?index=equities&from_date={f}&to_date={t}"
PIT_GG = API + "/corporates-pit-gg?index=equities&from_date={f}&to_date={t}"
SAST_REG29 = API + "/corporate-sast-reg29?index=equities&from_date={f}&to_date={t}"
SAST_SDD = API + "/corporate-shareholding-disclosure?type=reg29&from_date={f}&to_date={t}"
PLEDGES = API + "/corporate-pledgedata-sast3132?index=equities&from_date={f}&to_date={t}"
EQUITY_LISTS = {
    "EQUITY_L.csv": ARCHIVES + "/content/equities/EQUITY_L.csv",
    "SME_EQUITY_L.csv": ARCHIVES + "/emerge/corporates/content/SME_EQUITY_L.csv",
}

PIT_LEGACY_LAST = date(2026, 4, 30)
PIT_GG_FIRST = date(2026, 5, 1)
SDD_FIRST = date(2020, 1, 1)
SETTLE_DAYS = 8
FRESH_HOURS = 12.0


@dataclass
class Stats:
    requests: int = 0
    cached: int = 0
    windows: int = 0
    filings: int = 0
    xbrl_missing: list[str] = field(default_factory=list)
    xbrl_bad: list[str] = field(default_factory=list)
    ixbrl_used: int = 0


def windows(start: date, end: date, months: int = 1) -> Iterator[tuple[date, date]]:
    """Calendar-month windows clipped to [start, end]."""
    cur = date(start.year, start.month, 1)
    while cur <= end:
        y, m = divmod(cur.month - 1 + months, 12)
        nxt = date(cur.year + y, m + 1, 1)
        yield max(cur, start), min(nxt - timedelta(days=1), end)
        cur = nxt


def _ddmmyyyy(d: date) -> str:
    return d.strftime("%d-%m-%Y")


def _settled(path: Path, win_end: date, today: date) -> bool:
    if not path.exists():
        return False
    if win_end <= today - timedelta(days=SETTLE_DAYS):
        return True
    mtime = datetime.fromtimestamp(path.stat().st_mtime)
    if mtime.date() >= win_end + timedelta(days=SETTLE_DAYS):
        return True
    return (time.time() - path.stat().st_mtime) < FRESH_HOURS * 3600


def _check_json(body: bytes) -> None:
    try:
        x = json.loads(body.decode("utf-8", errors="replace"))
    except ValueError as e:
        raise NseFetchError(f"not JSON: {body[:120]!r}") from e
    if not isinstance(x, (dict, list)):
        raise NseFetchError(f"unexpected JSON: {body[:120]!r}")
    if isinstance(x, dict) and "data" not in x:
        raise NseFetchError(f"JSON without data: {body[:200]!r}")


def _check_deals_csv(body: bytes) -> None:
    head = body[:200].decode("utf-8-sig", errors="replace").lstrip('﻿"').lower()
    if not head.startswith("date"):
        raise NseFetchError(f"not a deals CSV: {body[:120]!r}")


def _window_bodies(
    client: NseClient,
    url_tmpl: str,
    raw_dir: Path,
    ext: str,
    start: date,
    end: date,
    today: date,
    stats: Stats,
    check: Callable[[bytes], None],
    **fmt: str,
) -> Iterator[bytes]:
    for f, t in windows(start, end):
        path = raw_dir / f"{f:%Y%m%d}_{t:%Y%m%d}.{ext}"
        stats.windows += 1
        if _settled(path, t, today):
            stats.cached += 1
            yield path.read_bytes()
            continue
        stats.requests += 1
        yield cached_get(client, url_tmpl.format(f=_ddmmyyyy(f), t=_ddmmyyyy(t), **fmt), path, refetch=True, check=check)


def collect_deals(
    client: NseClient, raw: Path, start: date, end: date, today: date, stats: Stats, *, latest: bool = False
) -> pl.DataFrame:
    frames = []
    for kind in ("bulk", "block"):
        for body in _window_bodies(
            client, DEALS_HIST, raw / "deals" / kind, "csv", start, end, today, stats, _check_deals_csv, kind=kind
        ):
            frames.append(parse.deals_csv(body, kind))
        if latest:
            stats.requests += 1
            body = client.get(DEALS_LATEST.format(kind=kind))
            _check_deals_csv(body)
            df = parse.deals_csv(body, kind)
            if df.height:
                d = df["date"].max()
                p = raw / "deals" / "latest" / f"{kind}_{d:%Y%m%d}.csv"
                p.parent.mkdir(parents=True, exist_ok=True)
                p.write_bytes(body)
                frames.append(df.filter(pl.col("date").is_between(start, end)))
    out = pl.concat(frames) if frames else store.empty("deals")
    return out.filter(pl.col("date").is_between(start, end))


def _xbrl_facts(client: NseClient, filing: dict, cache: Path, stats: Stats) -> dict | None:
    app = filing["filing_id"]
    for kind, url, ext, parser in (
        ("xml", filing.get("xml"), "xml", xbrl.parse_xml),
        ("ixbrl", filing.get("ixbrl"), "html", xbrl.parse_ixbrl),
    ):
        if not url:
            continue
        path = cache / f"{app}.{ext}"
        try:
            if path.exists():
                stats.cached += 1
                body = path.read_bytes()
            else:
                stats.requests += 1
                body = cached_get(client, url, path)
        except NseBlockedError:
            raise
        except NseNotFoundError:
            continue
        except NseFetchError as e:
            stats.xbrl_bad.append(f"{app}:{kind}:{e}"[:200])
            continue
        try:
            facts = parser(body)
        except xbrl.XbrlParseError:
            stats.xbrl_bad.append(f"{app}:{kind}")
            continue
        if kind == "ixbrl":
            stats.ixbrl_used += 1
        return facts
    stats.xbrl_missing.append(app)
    return None


def collect_insider(
    client: NseClient,
    raw: Path,
    start: date,
    end: date,
    today: date,
    stats: Stats,
    progress: Callable[[str], None] | None = None,
) -> pl.DataFrame:
    frames = []
    if start <= PIT_LEGACY_LAST:
        for body in _window_bodies(
            client, PIT_LEGACY, raw / "insider" / "pit", "json", start, min(end, PIT_LEGACY_LAST), today, stats, _check_json
        ):
            frames.append(parse.pit_legacy(body))
    if end >= PIT_GG_FIRST:
        filings: dict[str, dict] = {}
        for body in _window_bodies(
            client, PIT_GG, raw / "insider" / "pitgg", "json", max(start, PIT_GG_FIRST), end, today, stats, _check_json
        ):
            for f in parse.pitgg_listing(body):
                filings[f["filing_id"]] = f
        cache = raw / "insider" / "xbrl"
        rows = []
        for i, f in enumerate(sorted(filings.values(), key=lambda x: int(x["filing_id"]) if x["filing_id"].isdigit() else 0)):
            stats.filings += 1
            if progress and i % 100 == 0:
                progress(f"insider xbrl {i}/{len(filings)}")
            facts = _xbrl_facts(client, f, cache, stats)
            if facts:
                rows.extend(parse.pit_filing_rows(f, facts))
        frames.append(store.frame("insider", rows))
    if not frames:
        return store.empty("insider")
    return pl.concat(frames)


def collect_sast(client: NseClient, raw: Path, start: date, end: date, today: date, stats: Stats) -> pl.DataFrame:
    frames = [
        parse.sast_reg29(b)
        for b in _window_bodies(client, SAST_REG29, raw / "sast" / "reg29", "json", start, end, today, stats, _check_json)
    ]
    if end >= SDD_FIRST:
        frames += [
            parse.sast_sdd(b)
            for b in _window_bodies(
                client, SAST_SDD, raw / "sast" / "sdd", "json", max(start, SDD_FIRST), end, today, stats, _check_json
            )
        ]
    return pl.concat(frames) if frames else store.empty("sast")


def collect_pledges(client: NseClient, raw: Path, start: date, end: date, today: date, stats: Stats) -> pl.DataFrame:
    frames = [
        parse.pledges(b)
        for b in _window_bodies(client, PLEDGES, raw / "pledges" / "sast3132", "json", start, end, today, stats, _check_json)
    ]
    return pl.concat(frames) if frames else store.empty("pledges")


def refresh_equity_lists(client: NseClient, raw: Path, max_age_days: int = 7) -> list[Path]:
    """Current NSE main-board and SME listings, the ISIN fallback for symbols symbol_history lacks."""
    out = []
    for name, url in EQUITY_LISTS.items():
        path = raw / "ref" / name
        fresh = path.exists() and (time.time() - path.stat().st_mtime) < max_age_days * 86400
        if not fresh:
            with contextlib.suppress(NseNotFoundError):
                cached_get(client, url, path, refetch=True)
        if path.exists():
            out.append(path)
    return out
