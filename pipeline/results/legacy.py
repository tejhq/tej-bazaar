"""Legacy NSE financial results listing (`corporates-financial-results`), XBRL from May 2018.

One listing call per calendar month and period type. `Quarterly` rows carry the
reporting period; an `Annual` row points at the same XBRL file as its Q4 row
and adds the full-year dates. The API works without cookies, so no warm-up.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote

from pipeline.results import fetch, listing

API = "https://www.nseindia.com/api/corporates-financial-results?index=equities"
RANGE_URL = API + "&from_date={f}&to_date={t}&period={period}"
SYMBOL_URL = API + "&symbol={sym}&period={period}"
PERIODS = ("Quarterly", "Annual")
HEADERS = {"User-Agent": "tej-bazaar/1.0", "Accept": "application/json, application/xml, text/xml, */*"}
FIRST_FILING = date(2018, 5, 1)


def client(min_gap: float, log_path: Path | None, **kw) -> fetch.ResultsClient:
    c = fetch.ResultsClient(min_gap=min_gap, log_path=log_path, headers=dict(HEADERS), **kw)
    c.warmed = True
    return c


def range_path(raw: Path, period: str, start: date, end: date) -> Path:
    return raw / "range" / f"{period.lower()}_{start:%Y%m%d}_{end:%Y%m%d}.json"


def symbol_path(raw: Path, period: str, symbol: str) -> Path:
    return raw / "symbol" / f"{period.lower()}_{quote(symbol, safe='')}.json"


def _rows(body: bytes, url: str) -> list[dict]:
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise fetch.FetchError(f"non-JSON body from {url}: {e}") from e
    if not isinstance(data, list):
        raise fetch.FetchError(f"expected a JSON list from {url}")
    return data


def _run(
    c: fetch.ResultsClient,
    jobs: Iterable[tuple[str, str, Path, bool]],
    progress: Callable[[str], None] | None,
) -> fetch.FetchReport:
    rep = fetch.FetchReport()
    t0 = time.monotonic()
    for key, url, path, reuse in jobs:
        if reuse and path.exists():
            rep.cached.append(key)
            continue
        try:
            body = c.get(url)
            rows = _rows(body, url)
        except fetch.BlockedError as e:
            rep.blocked.append(key)
            rep.failed[key] = str(e)
            rep.aborted = True
            break
        except fetch.FetchError as e:
            rep.failed[key] = str(e)
            continue
        fetch._store(path, body)
        (rep.fetched if rows else rep.empty).append(key)
        if progress:
            progress(f"{key}: {len(rows)} records")
    rep.seconds = time.monotonic() - t0
    return rep


def fetch_range(
    c: fetch.ResultsClient,
    start: date,
    end: date,
    raw: Path,
    *,
    today: date,
    refresh: bool = False,
    progress: Callable[[str], None] | None = None,
) -> fetch.FetchReport:
    """Every record filed in [start, end], one call per month and period type.

    Stops at the first 403 or 429. Settled months are reused unless `refresh`.
    """
    jobs = []
    for s, e in fetch.windows(start, end):
        settled = e <= today - timedelta(days=fetch.SETTLE_DAYS)
        for p in PERIODS:
            url = RANGE_URL.format(f=f"{s:%d-%m-%Y}", t=f"{e:%d-%m-%Y}", period=p)
            jobs.append((f"{p} {s}..{e}", url, range_path(raw, p, s, e), settled and not refresh))
    return _run(c, jobs, progress)


def fetch_symbols(
    c: fetch.ResultsClient,
    symbols: Iterable[str],
    raw: Path,
    *,
    refresh: bool = False,
    progress: Callable[[str], None] | None = None,
) -> fetch.FetchReport:
    """Full legacy history per symbol, one call per period type."""
    jobs = []
    for sym in symbols:
        for p in PERIODS:
            url = SYMBOL_URL.format(sym=quote(sym, safe=""), period=p)
            jobs.append((f"{p} {sym}", url, symbol_path(raw, p, sym), not refresh))
    return _run(c, jobs, progress)


def _name(r: dict[str, Any]) -> str | None:
    n = (r.get("xbrl") or "").rsplit("/", 1)[-1]
    return n if n.lower().endswith(".xml") else None


def _row(recs: list[dict[str, Any]], source: str) -> dict[str, Any] | None:
    """One filing from every listing record that points at the same XBRL file."""
    recs = [r for r in recs if r["_to"]]
    if not recs:
        return None
    r = min(recs, key=lambda r: (-r["_to"].toordinal(), r.get("period") != "Quarterly", r["_at"] is None, r["_at"], str(r.get("seqNumber"))))
    name = _name(r)
    filed = listing._ts(r.get("filingDate"))
    url = r["xbrl"].strip() if name else None
    return {
        "filing_id": name[:-4] if name else f"L{r.get('seqNumber')}",
        "symbol": listing._text(r.get("symbol")),
        "company": listing._text(r.get("companyName")),
        "quarter_end": r["_to"],
        "nature": listing.nature_of(r.get("consolidated")),
        "audited": listing.audited_of(r.get("audited")),
        "type_sub": None,
        "is_revision": False,
        "broadcast_at": r["_at"] or filed,
        "broadcast_src": "broadcast" if r["_at"] else ("filing" if filed else None),
        "created_at": filed,
        "revised_at": None,
        "revision_remark": None,
        "format": listing.format_of(url),
        "xbrl_url": url,
        "listing_source": source,
        "isin_listed": listing._text(r.get("isin")),
        "listed": sorted({(x["_from"], x["_to"]) for x in recs if x["_from"] and x["_from"] <= x["_to"]}),
    }


def read_raw(raw: Path) -> list[dict[str, Any]]:
    """Every cached legacy filing: one per XBRL file, plus records that never had one.

    The legacy listing has no revision marker, so a filing is a revision when
    an earlier one exists for the same symbol, nature and listed period.
    """
    groups: dict[str, list[dict[str, Any]]] = {}
    src: dict[str, str] = {}
    seen: set[tuple] = set()
    for sub in ("range", "symbol"):
        for p in sorted((raw / sub).glob("*.json")):
            for r in json.loads(p.read_bytes()):
                key = (r.get("seqNumber"), r.get("symbol"), r.get("params"), _name(r))
                if key in seen:
                    continue
                seen.add(key)
                r["_from"], r["_to"], r["_at"] = listing._date(r.get("fromDate")), listing._date(r.get("toDate")), listing._ts(r.get("broadCastDate"))
                gid = _name(r) or f"L{r.get('seqNumber')}"
                groups.setdefault(gid, []).append(r)
                src.setdefault(gid, f"legacy-{sub}:{p.stem}")
    rows = [x for g, recs in groups.items() if (x := _row(recs, src[g]))]
    first: set[tuple] = set()
    for x in sorted((x for x in rows if x["xbrl_url"] and x["broadcast_at"]), key=lambda x: (x["broadcast_at"], x["filing_id"])):
        keys = {(x["symbol"], x["nature"], per) for per in x["listed"] if per[1] == x["quarter_end"]}
        x["is_revision"] = bool(keys & first)
        first |= keys
    return rows
