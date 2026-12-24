"""Polite plain-HTTP fetch of the NSE shareholding listing, cached raw on disk.

Two shapes of the same endpoint return the same record shape:
- per symbol (`symbol=X`): the full history of one company, Dec 2015 onward;
- per submission window (`from_date`/`to_date`): every filing whose original
  submission date falls in the window, across symbols, including delisted
  companies. A revision keeps the original submission date, so it shows up in
  that old window, not in the window it was broadcast in.

Plain `requests`, one fixed browser UA, no TLS impersonation, no proxies. A
best-effort homepage hit seeds cookies once; its failure is not fatal. 403,
429, 5xx and network errors retry with backoff (403 with a longer one). A run
stops after `max_blocked` consecutive symbols end in 403.
"""

from __future__ import annotations

import json
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import quote, unquote

import requests

HOME = "https://www.nseindia.com/"
API = "https://www.nseindia.com/api/corporate-share-holdings-master?index=equities"
SYMBOL_URL = API + "&symbol={sym}"
RANGE_URL = API + "&from_date={f}&to_date={t}"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-shareholding-pattern",
}
RETRY_STATUS = {403, 429, 500, 502, 503, 504}
SETTLE_DAYS = 8


class ShpFetchError(RuntimeError):
    """A listing could not be fetched after retries, or the body was not a JSON list."""


class ShpBlockedError(ShpFetchError):
    """NSE kept answering 403."""


@dataclass
class ShpClient:
    min_gap: float = 2.0
    retries: int = 3
    backoff: float = 10.0
    block_backoff: float = 60.0
    timeout: float = 45.0
    log_path: Path | None = None
    headers: dict[str, str] = field(default_factory=lambda: dict(HEADERS))
    session: requests.Session = field(default_factory=requests.Session)
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    requests: int = 0
    warmed: bool = False
    _last: float | None = None

    def _wait(self) -> None:
        if self._last is not None:
            left = self.min_gap - (self.clock() - self._last)
            if left > 0:
                self.sleep(left)
        self._last = self.clock()

    def _log(self, status: object, n: int, url: str) -> None:
        if self.log_path is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("a") as f:
            f.write(f"{datetime.now():%Y-%m-%dT%H:%M:%S}\t{status}\t{n}\t{url}\n")

    def warm_up(self) -> int | None:
        """Hit the homepage once so any cookies it sets ride along. Never raises."""
        self.warmed = True
        self._wait()
        self.requests += 1
        try:
            r = self.session.get(HOME, headers=self.headers, timeout=self.timeout)
        except requests.RequestException as e:
            self._log(f"ERR:{type(e).__name__}", 0, HOME)
            return None
        self._log(r.status_code, len(r.content), HOME)
        return r.status_code

    def get(self, url: str) -> bytes:
        if not self.warmed:
            self.warm_up()
        last = ""
        status = 0
        for attempt in range(1, self.retries + 1):
            self._wait()
            self.requests += 1
            try:
                r = self.session.get(url, headers=self.headers, timeout=self.timeout)
            except requests.RequestException as e:
                last, status = type(e).__name__, 0
                self._log(f"ERR:{last}", 0, url)
            else:
                self._log(r.status_code, len(r.content), url)
                if r.status_code == 200:
                    return r.content
                status, last = r.status_code, f"HTTP {r.status_code}"
                if status not in RETRY_STATUS:
                    raise ShpFetchError(f"{last} for {url}")
            if attempt < self.retries:
                base = self.block_backoff if status == 403 else self.backoff
                self.sleep(base * 2 ** (attempt - 1))
        if status == 403:
            raise ShpBlockedError(f"403 for {url} after {self.retries} attempts")
        raise ShpFetchError(f"{last} for {url} after {self.retries} attempts")


def check_listing(body: bytes, url: str) -> list[dict]:
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        raise ShpFetchError(f"non-JSON body from {url}: {e}") from e
    if not isinstance(data, list):
        raise ShpFetchError(f"expected a JSON list from {url}, got {type(data).__name__}")
    return data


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
    aborted: bool = False
    seconds: float = 0.0


def fetch_symbols(
    client: ShpClient,
    symbols: Iterable[str],
    raw: Path,
    *,
    refresh: bool = False,
    max_age_days: float | None = None,
    max_blocked: int = 3,
    progress: Callable[[str], None] | None = None,
) -> FetchReport:
    """Fetch the full listing per symbol into `raw/symbol/<SYM>.json`.

    A cached symbol is skipped unless `refresh`, or its file is older than
    `max_age_days`. An empty list is cached too (no filings yet).
    """
    rep = FetchReport()
    t0 = time.monotonic()
    streak = 0
    for sym in symbols:
        path = symbol_path(raw, sym)
        if not refresh and _fresh(path, max_age_days):
            rep.cached.append(sym)
            continue
        url = SYMBOL_URL.format(sym=quote(sym, safe=""))
        try:
            body = client.get(url)
            rows = check_listing(body, url)
        except ShpBlockedError as e:
            rep.blocked.append(sym)
            rep.failed[sym] = str(e)
            streak += 1
            if progress:
                progress(f"{sym}: blocked ({streak} in a row)")
            if streak >= max_blocked:
                rep.aborted = True
                break
            continue
        except ShpFetchError as e:
            rep.failed[sym] = str(e)
            if progress:
                progress(f"{sym}: {e}")
            continue
        streak = 0
        _store(path, body)
        (rep.fetched if rows else rep.empty).append(sym)
        if progress:
            progress(f"{sym}: {len(rows)} filings")
    rep.seconds = time.monotonic() - t0
    return rep


def windows(start: date, end: date) -> list[tuple[date, date]]:
    """Calendar-month windows clipped to [start, end]."""
    out = []
    cur = date(start.year, start.month, 1)
    while cur <= end:
        nxt = date(cur.year + cur.month // 12, cur.month % 12 + 1, 1)
        out.append((max(cur, start), min(nxt - timedelta(days=1), end)))
        cur = nxt
    return out


def fetch_range(
    client: ShpClient,
    start: date,
    end: date,
    raw: Path,
    *,
    today: date,
    refresh: bool = False,
    progress: Callable[[str], None] | None = None,
) -> FetchReport:
    """Fetch every filing submitted in [start, end], one request per calendar month.

    A month that ended at least SETTLE_DAYS ago is reused from cache unless
    `refresh`; a later one is always refetched. Revisions of a cached month
    land only with `refresh`.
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
        url = RANGE_URL.format(f=f"{s:%d-%m-%Y}", t=f"{e:%d-%m-%Y}")
        try:
            body = client.get(url)
            rows = check_listing(body, url)
        except ShpBlockedError as err:
            rep.blocked.append(key)
            rep.failed[key] = str(err)
            rep.aborted = True
            break
        except ShpFetchError as err:
            rep.failed[key] = str(err)
            continue
        _store(path, body)
        (rep.fetched if rows else rep.empty).append(key)
        if progress:
            progress(f"{key}: {len(rows)} filings")
    rep.seconds = time.monotonic() - t0
    return rep
