"""NSE Indices press releases: list, select, download and convert to text."""

from __future__ import annotations

import html
import re
import shutil
import subprocess
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path

from pipeline.indices.fetch import PoliteFetcher

PRESS_RELEASE_URL = "https://www.niftyindices.com/press-release"
BASE = "https://www.niftyindices.com"

_SKIP = re.compile(
    r"SDL|G-?Sec|Fixed Income|Bond|BHARAT|Debt|T-?Bill|Money Market|Gilt|Target Maturity|AAA|"
    r"\bIPO\b|\bSME\b|\bETF\b|Korea|Hong Kong|SGX|Arbitration|\bAIF\b|forex|Conference|"
    r"shareholding|IOSCO|reference rate|launch|Expiration|Rebrands|dissemination|trading session|"
    r"Passive Funds|Multi Asset",
    re.I,
)


@dataclass(frozen=True)
class Release:
    date: date
    title: str
    url: str

    @property
    def stem(self) -> str:
        return Path(self.url).stem


def parse_release_index(page: str) -> list[Release]:
    out = []
    for m in re.finditer(r'data-date="([^"]+)".*?href=\'([^\']+)\'[^>]*>(.*?)</a>', page, re.S):
        try:
            d = datetime.strptime(m.group(1).strip(), "%b %d, %Y").date()
        except ValueError:
            continue
        title = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", m.group(3)))).strip()
        href = m.group(2).strip()
        if not href.lower().endswith(".pdf"):
            continue
        out.append(Release(d, title, BASE + href if href.startswith("/") else href))
    return sorted(set(out), key=lambda r: (r.date, r.url))


def select_equity(releases: list[Release], since: date) -> list[Release]:
    """Every release from `since` that may touch equity index membership.

    Deliberately wide: the parser decides from the text which indices a
    release changes, so a title variant cannot hide a change.
    """
    return [r for r in releases if r.date >= since and not _SKIP.search(r.title)]


def fetch_index_page(fetcher: PoliteFetcher, raw: Path, *, refresh: bool = False) -> str:
    body = fetcher.cached(PRESS_RELEASE_URL, raw / "press-release.html", refresh=refresh)
    return (body or b"").decode("utf-8", errors="replace")


def pdf_to_text(pdf: Path, txt: Path) -> str:
    if txt.exists() and txt.stat().st_mtime >= pdf.stat().st_mtime:
        return txt.read_text(errors="replace")
    if shutil.which("pdftotext") is None:
        raise RuntimeError("pdftotext (poppler-utils) is required to read press releases")
    txt.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["pdftotext", "-layout", str(pdf), str(txt)], check=True, capture_output=True)
    return txt.read_text(errors="replace")


def release_texts(
    releases: list[Release], fetcher: PoliteFetcher, raw: Path, *, log=print
) -> dict[str, str]:
    """Download (cached) and convert each release. Missing PDFs are skipped and logged."""
    out = {}
    for r in releases:
        pdf = raw / "pdf" / f"{r.stem}.pdf"
        try:
            body = fetcher.cached(r.url, pdf, allow_404=True)
        except Exception as e:  # noqa: BLE001
            log(f"release {r.stem}: fetch failed ({e})")
            continue
        if body is None:
            log(f"release {r.stem}: 404")
            continue
        if not body.startswith(b"%PDF"):
            log(f"release {r.stem}: not a PDF")
            continue
        out[r.stem] = pdf_to_text(pdf, raw / "txt" / f"{r.stem}.txt")
    return out
