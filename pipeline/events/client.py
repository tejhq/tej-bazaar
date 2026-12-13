"""Polite plain-HTTP client for NSE pages, APIs and archives.

One request at a time, at least `min_interval` seconds apart, UA `Mozilla/5.0`,
no cookies carried over, no impersonation. 5xx and network errors retry with
backoff; 403 stops at once with NseBlockedError so a caller can halt the run.
"""

from __future__ import annotations

import time
from pathlib import Path

import requests

UA = "Mozilla/5.0"
NSE_WWW = "https://www.nseindia.com"


class NseFetchError(RuntimeError):
    """Network or HTTP failure after retries, or a body that is not what was asked for."""


class NseBlockedError(NseFetchError):
    """NSE answered 403. Do not retry or work around it."""


class NseNotFoundError(NseFetchError):
    """NSE answered 404."""


class NseClient:
    def __init__(
        self,
        *,
        min_interval: float = 1.2,
        retries: int = 3,
        backoff_seconds: float = 5.0,
        timeout: float = 90.0,
        session: requests.Session | None = None,
        log_path: Path | None = None,
    ) -> None:
        self.min_interval = min_interval
        self.retries = retries
        self.backoff_seconds = backoff_seconds
        self.timeout = timeout
        self.session = session or requests.Session()
        self.log_path = log_path
        self.requests = 0
        self._last = 0.0

    def _throttle(self) -> None:
        gap = time.monotonic() - self._last
        if gap < self.min_interval:
            time.sleep(self.min_interval - gap)
        self._last = time.monotonic()

    def _log(self, status: object, size: int, url: str) -> None:
        if self.log_path is None:
            return
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        with self.log_path.open("a") as f:
            f.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S')}\t{status}\t{size}\t{url}\n")

    def get(self, url: str) -> bytes:
        last_err = ""
        for attempt in range(self.retries + 1):
            if attempt:
                time.sleep(self.backoff_seconds * (3 ** (attempt - 1)))
            self._throttle()
            self.requests += 1
            self.session.cookies.clear()
            try:
                resp = self.session.get(
                    url,
                    headers={"User-Agent": UA, "Accept": "*/*"},
                    timeout=self.timeout,
                    allow_redirects=True,
                )
            except requests.RequestException as e:
                last_err = f"{type(e).__name__}: {e}"
                self._log("ERR", 0, url)
                continue
            self._log(resp.status_code, len(resp.content), url)
            if resp.status_code == 200:
                return resp.content
            if resp.status_code == 403:
                raise NseBlockedError(f"403 from NSE for {url}; stopping, not retrying")
            if resp.status_code == 404:
                raise NseNotFoundError(f"404 for {url}")
            last_err = f"HTTP {resp.status_code}"
            if resp.status_code < 500 and resp.status_code != 429:
                break
        raise NseFetchError(f"{url}: {last_err} after {self.retries + 1} attempts")


def cached_get(
    client: NseClient,
    url: str,
    path: Path,
    *,
    refetch: bool = False,
    check=None,
) -> bytes:
    """Return the body at `path` if cached, else fetch `url`, check it and store it.

    `check(body)` raises NseFetchError on a body that must not be cached.
    """
    if path.exists() and not refetch:
        return path.read_bytes()
    body = client.get(url)
    if check is not None:
        check(body)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    tmp.write_bytes(body)
    tmp.replace(path)
    return body
