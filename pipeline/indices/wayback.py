"""Wayback Machine captures of constituent CSVs, for validation only.

Never feeds the reconstruction. Fetched at one request per 20 to 30 s with a
300 s backoff, per the archive's tolerance.
"""

from __future__ import annotations

import json
import re
from datetime import date, datetime
from pathlib import Path

from pipeline.indices.fetch import IndicesFetchError, PoliteFetcher
from pipeline.indices.snapshot import ConstituentsError, parse_constituents

CDX = "https://web.archive.org/cdx/search/cdx?url={url}&matchType=prefix&output=json&fl=timestamp,original,statuscode,digest&filter=statuscode:200&collapse=digest"
PREFIXES = (
    "www.nseindia.com/content/indices/",
    "nseindia.com/content/indices/",
    "www1.nseindia.com/content/indices/",
    "archives.nseindia.com/content/indices/",
    "nsearchives.nseindia.com/content/indices/",
    "www.niftyindices.com/IndexConstituent/",
    "niftyindices.com/IndexConstituent/",
)
FILES = {
    "NIFTY 50": re.compile(r"ind_(nifty|nifty50|cnxnifty|s&pcnxnifty)list\.csv$"),
    "NIFTY NEXT 50": re.compile(r"ind_(junior|jrnifty|niftyjunior|cnxjunior|cnxniftyjunior|niftynext50)list\.csv$"),
    "NIFTY 100": re.compile(r"ind_(cnx100|nifty100)list\.csv$"),
    "NIFTY 200": re.compile(r"ind_(cnx200|nifty200)list\.csv$"),
    "NIFTY 500": re.compile(r"ind_(cnx500|nifty500|s&pcnx500)list\.csv$"),
    "NIFTY BANK": re.compile(r"ind_(bank|cnxbank|niftybank|banknifty)list\.csv$"),
}


def slug(index: str) -> str:
    return index.lower().replace(" ", "")


def cdx_rows(fetcher: PoliteFetcher, raw: Path, *, refresh: bool = False, log=print) -> list[tuple[str, str, str]]:
    """(timestamp, original, digest) for every constituent CSV capture under the known prefixes."""
    out = []
    for p in PREFIXES:
        path = raw / "cdx" / (p.strip("/").replace("/", "_") + ".json")
        try:
            body = fetcher.cached(CDX.format(url=p), path, refresh=refresh)
        except IndicesFetchError as e:
            log(f"cdx {p}: {e}")
            continue
        try:
            rows = json.loads(body or b"[]")
        except json.JSONDecodeError:
            log(f"cdx {p}: not json")
            continue
        for r in rows[1:]:
            out.append((r[0], r[1], r[3]))
    return out


def classify(original: str) -> str | None:
    name = original.split("?")[0].rsplit("/", 1)[-1].lower()
    for idx, rx in FILES.items():
        if rx.search(name):
            return idx
    return None


def pick(rows: list[tuple[str, str, str]], index: str, since: date, limit: int) -> list[tuple[str, str]]:
    """Distinct-content captures of one index from `since`, spread evenly over time, at most `limit`."""
    seen, cand = set(), []
    for ts, orig, dig in sorted(rows):
        if classify(orig) != index or dig in seen or ts[:8] < since.strftime("%Y%m%d"):
            continue
        seen.add(dig)
        cand.append((ts, orig))
    if len(cand) <= limit:
        return cand
    step = (len(cand) - 1) / (limit - 1)
    return [cand[round(i * step)] for i in range(limit)]


def fetch_captures(
    fetcher: PoliteFetcher, raw: Path, picks: dict[str, list[tuple[str, str]]], *, log=print
) -> dict[str, list[tuple[date, Path]]]:
    out: dict[str, list[tuple[date, Path]]] = {}
    for index, caps in picks.items():
        for ts, orig in caps:
            path = raw / slug(index) / f"{ts}.csv"
            bad = path.with_suffix(".bad")
            if bad.exists():
                continue
            try:
                body = fetcher.cached(f"https://web.archive.org/web/{ts}id_/{orig}", path)
            except IndicesFetchError as e:
                log(f"wayback {index} {ts}: {e}")
                continue
            try:
                parse_constituents(body or b"", skip_dummies=True)
            except ConstituentsError as e:
                log(f"wayback {index} {ts}: {e}")
                path.rename(bad)
                continue
            out.setdefault(index, []).append((datetime.strptime(ts[:8], "%Y%m%d").date(), path))
    return out


def local_captures(raw: Path) -> dict[str, list[tuple[date, Path]]]:
    out: dict[str, list[tuple[date, Path]]] = {}
    for index in FILES:
        for p in sorted((raw / slug(index)).glob("*.csv")):
            out.setdefault(index, []).append((datetime.strptime(p.stem[:8], "%Y%m%d").date(), p))
    return out
