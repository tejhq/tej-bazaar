"""Polite plain-HTTP fetcher for NSE Indices files, with an on-disk raw cache.

Plain `requests` with UA `Mozilla/5.0`. No TLS impersonation, no cookie
harvesting, no anti-bot workarounds. One request per `min_gap` seconds per
host class, exponential backoff on 429, 5xx and connection errors.
web.archive.org gets its own slower clock and a long backoff; it is used for
validation only.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import requests

USER_AGENT = "Mozilla/5.0"
NSE_GAP = 1.25
WAYBACK_GAP = 25.0
WAYBACK_BACKOFF = 300.0
RETRY_STATUS = {429, 500, 502, 503, 504}


class IndicesFetchError(RuntimeError):
    """A file could not be fetched after retries."""


@dataclass
class PoliteFetcher:
    min_gap: float = NSE_GAP
    wayback_gap: float = WAYBACK_GAP
    wayback_backoff: float = WAYBACK_BACKOFF
    retries: int = 3
    backoff: float = 5.0
    timeout: float = 60.0
    log_path: Path | None = None
    session: requests.Session | None = None
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    _last: dict[str, float] = field(default_factory=dict)

    def _wait(self, wayback: bool) -> None:
        lane = "wayback" if wayback else "default"
        gap = self.wayback_gap if wayback else self.min_gap
        last = self._last.get(lane)
        if last is not None:
            left = gap - (self.clock() - last)
            if left > 0:
                self.sleep(left)
        self._last[lane] = self.clock()

    def _log(self, status: str, n: int, url: str) -> None:
        if self.log_path is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("a") as f:
            f.write(f"{datetime.now():%Y-%m-%dT%H:%M:%S}\t{status}\t{n}\t{url}\n")

    def get(self, url: str, *, allow_404: bool = False) -> bytes | None:
        """GET `url`. Returns body, or None on 404 when `allow_404`."""
        wayback = "web.archive.org" in url
        sess = self.session or requests.Session()
        last_err = ""
        for attempt in range(1, self.retries + 1):
            self._wait(wayback)
            try:
                r = sess.get(url, headers={"User-Agent": USER_AGENT}, timeout=self.timeout)
            except requests.RequestException as e:
                last_err = type(e).__name__
                self._log(f"ERR:{last_err}", 0, url)
            else:
                self._log(str(r.status_code), len(r.content), url)
                if r.status_code == 200:
                    return r.content
                if r.status_code == 404:
                    if allow_404:
                        return None
                    raise IndicesFetchError(f"404 for {url}")
                last_err = f"HTTP {r.status_code}"
                if r.status_code not in RETRY_STATUS:
                    raise IndicesFetchError(f"{last_err} for {url}")
            if attempt < self.retries:
                self.sleep(self.wayback_backoff if wayback else self.backoff * 2 ** (attempt - 1))
        raise IndicesFetchError(f"{last_err} for {url} after {self.retries} attempts")

    def cached(self, url: str, path: Path, *, refresh: bool = False, allow_404: bool = False) -> bytes | None:
        """Return `path` if cached, else fetch `url` into it."""
        if path.exists() and not refresh:
            return path.read_bytes()
        body = self.get(url, allow_404=allow_404)
        if body is None:
            return None
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".part")
        tmp.write_bytes(body)
        tmp.replace(path)
        return body
