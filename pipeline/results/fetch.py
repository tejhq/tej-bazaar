"""Polite plain-HTTP fetch of the NSE Integrated Filing (Financials) listing and its XBRL.

Listing endpoint `api/integrated-filing-results`, two shapes, same record:
- per symbol (`symbol=X&period_ended=all`): every Integrated Filing of one company;
- per window (`from_date`/`to_date`, DD-MM-YYYY): every filing created in the
  window across symbols. A revision is a new record created on its own day,
  so it lands in the window it was filed in.
Both are paginated (`page` is 1-based, `size` up to a few thousand).

XBRL instances come from the static archive host with no cookie. Each one is
kept zstd-compressed under `raw/.../xbrl/<YYYY-MM>/<file>.zst`, never public.
"""

from __future__ import annotations

import json
import math
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote, unquote

import pyarrow as pa
import requests

from pipeline.shareholding.fetch import (
    HEADERS as SHP_HEADERS,
)
from pipeline.shareholding.fetch import (
    RETRY_STATUS,
    ShpBlockedError,
    ShpClient,
    ShpFetchError,
    windows,
)

API = "https://www.nseindia.com/api/integrated-filing-results?index=equities&type=Integrated%20Filing-%20Financials"
SYMBOL_URL = API + "&symbol={sym}&period_ended=all&page={page}&size={size}"
RANGE_URL = API + "&from_date={f}&to_date={t}&page={page}&size={size}"
ARCHIVE_PREFIX = "https://nsearchives.nseindia.in/corporate/"
HEADERS = {**SHP_HEADERS, "Referer": "https://www.nseindia.com/companies-listing/corporate-integrated-filing"}
XBRL_HEADERS = {k: v for k, v in HEADERS.items() if k != "Accept"} | {"Accept": "application/xml, text/xml, */*"}
PAGE_SIZE = 2000
SYMBOL_PAGE_SIZE = 200
SETTLE_DAYS = 8
INSURER_MARKERS = ("_LI_", "IF_INS_", "_GI_", "INSURANCE")

BLOCK_STATUS = {403, 429}

FetchError = ShpFetchError
BlockedError = ShpBlockedError


@dataclass
class ResultsClient(ShpClient):
    """ShpClient that never retries a 403 or 429: the first one raises BlockedError."""

    def get(self, url: str) -> bytes:
        if not self.warmed:
            self.warm_up()
        last = ""
        for attempt in range(1, self.retries + 1):
            self._wait()
            self.requests += 1
            try:
                r = self.session.get(url, headers=self.headers, timeout=self.timeout)
            except requests.RequestException as e:
                last = type(e).__name__
                self._log(f"ERR:{last}", 0, url)
            else:
                self._log(r.status_code, len(r.content), url)
                if r.status_code == 200:
                    return r.content
                last = f"HTTP {r.status_code}"
                if r.status_code in BLOCK_STATUS:
                    raise BlockedError(f"{last} for {url}")
                if r.status_code not in RETRY_STATUS:
                    raise FetchError(f"{last} for {url}")
            if attempt < self.retries:
                self.sleep(self.backoff * 2 ** (attempt - 1))
        raise FetchError(f"{last} for {url} after {self.retries} attempts")


def client(min_gap: float, log_path: Path | None, *, xbrl: bool = False, **kw) -> ResultsClient:
    c = ResultsClient(min_gap=min_gap, log_path=log_path, headers=dict(XBRL_HEADERS if xbrl else HEADERS), **kw)
    if xbrl:
        c.warmed = True
    return c


def check_page(body: bytes, url: str) -> tuple[list[dict], int]:
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise FetchError(f"non-JSON body from {url}: {e}") from e
    if not isinstance(data, dict) or not isinstance(data.get("data"), list):
        raise FetchError(f"expected an object with a data list from {url}")
    total = data.get("totalCount")
    rows = [r for r in data["data"] if isinstance(r, dict)]
    return rows, int(total) if isinstance(total, int) else len(rows)


def get_all(c: ShpClient, url_for: Callable[[int], str], size: int) -> list[dict]:
    """Walk pages until totalCount rows are in hand (or a short page ends it)."""
    out: list[dict] = []
    page = 1
    while True:
        url = url_for(page)
        rows, total = check_page(c.get(url), url)
        out += rows
        if len(out) >= total or len(rows) < size or page >= math.ceil(total / size):
            return out
        page += 1


def symbol_path(raw: Path, symbol: str) -> Path:
    return raw / "symbol" / f"{quote(symbol, safe='')}.json"


def symbol_of(path: Path) -> str:
    return unquote(path.stem)


def range_path(raw: Path, start: date, end: date) -> Path:
    return raw / "range" / f"{start:%Y%m%d}_{end:%Y%m%d}.json"


def _store(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    tmp.write_bytes(body)
    tmp.replace(path)


def _fresh(path: Path, max_age_days: float | None) -> bool:
    if not path.exists():
        return False
    if max_age_days is None:
        return True
    return (time.time() - path.stat().st_mtime) < max_age_days * 86400


@dataclass
class FetchReport:
    fetched: list[str] = field(default_factory=list)
    cached: list[str] = field(default_factory=list)
    empty: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    blocked: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    aborted: bool = False
    seconds: float = 0.0


def fetch_symbols(
    c: ShpClient,
    symbols: Iterable[str],
    raw: Path,
    *,
    refresh: bool = False,
    max_age_days: float | None = None,
    max_blocked: int = 1,
    progress: Callable[[str], None] | None = None,
) -> FetchReport:
    """Full Integrated Filing listing per symbol into `raw/symbol/<SYM>.json` (a JSON list)."""
    rep = FetchReport()
    t0 = time.monotonic()
    streak = 0
    for sym in symbols:
        path = symbol_path(raw, sym)
        if not refresh and _fresh(path, max_age_days):
            rep.cached.append(sym)
            continue
        q = quote(sym, safe="")
        try:
            rows = get_all(c, lambda p, q=q: SYMBOL_URL.format(sym=q, page=p, size=SYMBOL_PAGE_SIZE), SYMBOL_PAGE_SIZE)
        except BlockedError as e:
            rep.blocked.append(sym)
            rep.failed[sym] = str(e)
            streak += 1
            if progress:
                progress(f"{sym}: blocked ({streak} in a row)")
            if streak >= max_blocked:
                rep.aborted = True
                break
            continue
        except FetchError as e:
            rep.failed[sym] = str(e)
            if progress:
                progress(f"{sym}: {e}")
            continue
        streak = 0
        _store(path, json.dumps(rows).encode())
        (rep.fetched if rows else rep.empty).append(sym)
        if progress:
            progress(f"{sym}: {len(rows)} filings")
    rep.seconds = time.monotonic() - t0
    return rep


def fetch_range(
    c: ShpClient,
    start: date,
    end: date,
    raw: Path,
    *,
    today: date,
    refresh: bool = False,
    progress: Callable[[str], None] | None = None,
) -> FetchReport:
    """Every filing created in [start, end], one paginated call per calendar month.

    A month that ended at least SETTLE_DAYS ago is reused from cache unless
    `refresh`; a later one is always refetched.
    """
    rep = FetchReport()
    t0 = time.monotonic()
    for s, e in windows(start, end):
        key = f"{s}..{e}"
        path = range_path(raw, s, e)
        settled = e <= today - timedelta(days=SETTLE_DAYS)
        if path.exists() and settled and not refresh:
            rep.cached.append(key)
            continue
        f, t = f"{s:%d-%m-%Y}", f"{e:%d-%m-%Y}"
        try:
            rows = get_all(c, lambda p, f=f, t=t: RANGE_URL.format(f=f, t=t, page=p, size=PAGE_SIZE), PAGE_SIZE)
        except BlockedError as err:
            rep.blocked.append(key)
            rep.failed[key] = str(err)
            rep.aborted = True
            break
        except FetchError as err:
            rep.failed[key] = str(err)
            continue
        _store(path, json.dumps(rows).encode())
        (rep.fetched if rows else rep.empty).append(key)
        if progress:
            progress(f"{key}: {len(rows)} filings")
    rep.seconds = time.monotonic() - t0
    return rep


def is_insurer(url: str | None) -> bool:
    name = (url or "").rsplit("/", 1)[-1].upper()
    return any(m in name for m in INSURER_MARKERS)


def xbrl_name(url: str) -> str:
    return url.rsplit("/", 1)[-1]


def archive_path(raw: Path, url: str, created: datetime | None) -> Path:
    month = f"{created:%Y-%m}" if created else "unknown"
    return raw / "xbrl" / month / (xbrl_name(url) + ".zst")


def archived(raw: Path) -> dict[str, Path]:
    """XBRL file name -> archive path, for everything already on disk."""
    return {p.name[: -len(".zst")]: p for p in (raw / "xbrl").glob("*/*.zst")}


def write_zst(path: Path, body: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".zst.part")
    with pa.CompressedOutputStream(str(tmp), "zstd") as out:
        out.write(body)
    tmp.replace(path)


def read_zst(path: Path) -> bytes:
    with pa.CompressedInputStream(pa.OSFile(str(path)), "zstd") as f:
        return f.read()


def check_xbrl(body: bytes, url: str) -> None:
    head = body[:2048].lstrip().lower()
    if not head.startswith(b"<") or b"xbrl" not in head:
        raise FetchError(f"not an XBRL instance from {url} ({len(body)} bytes)")


@dataclass
class Wanted:
    url: str
    created: datetime | None
    key: str


def download(
    c: ShpClient,
    wanted: list[Wanted],
    raw: Path,
    *,
    max_files: int | None = None,
    max_blocked: int = 1,
    progress: Callable[[str], None] | None = None,
    every: int = 100,
) -> FetchReport:
    """Fetch each wanted XBRL not already archived. Stops after `max_blocked` 403 or 429 answers in a row."""
    rep = FetchReport()
    t0 = time.monotonic()
    have = archived(raw)
    streak = 0
    for w in wanted:
        name = xbrl_name(w.url)
        if name in have:
            rep.cached.append(name)
            continue
        if max_files is not None and len(rep.fetched) + len(rep.failed) >= max_files:
            rep.skipped.append(name)
            continue
        if not w.url.startswith(ARCHIVE_PREFIX):
            rep.failed[name] = f"unexpected host: {w.url}"
            continue
        try:
            body = c.get(w.url)
            check_xbrl(body, w.url)
        except BlockedError as e:
            rep.blocked.append(name)
            rep.failed[name] = str(e)
            streak += 1
            if progress:
                progress(f"{name}: blocked ({streak} in a row)")
            if streak >= max_blocked:
                rep.aborted = True
                break
            continue
        except FetchError as e:
            rep.failed[name] = str(e)
            if progress:
                progress(f"{name}: {e}")
            continue
        streak = 0
        path = archive_path(raw, w.url, w.created)
        write_zst(path, body)
        have[name] = path
        rep.fetched.append(name)
        if progress and len(rep.fetched) % every == 0:
            progress(f"{len(rep.fetched)} downloaded, {len(rep.failed)} failed, {time.monotonic() - t0:.0f}s")
    rep.seconds = time.monotonic() - t0
    return rep
