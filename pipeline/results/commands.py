"""CLI: `tej-bazaar results fetch | download | fetch-legacy | download-legacy | build`."""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated

import polars as pl
import typer
from rich.console import Console
from rich.table import Table

from pipeline.results import fetch, legacy, listing, store
from pipeline.shareholding.commands import (
    DEFAULT_DIR,
    IST,
    _equity_lists,
    _parse_date,
    _shard,
    universe_symbols,
)

console = Console()

app = typer.Typer(
    name="results",
    help="NSE quarterly results (P&L headline facts) from filed XBRL, Q1 FY19 onward. Private bucket only.",
    no_args_is_help=True,
)


def raw_dir(data_dir: Path) -> Path:
    return data_dir / "raw" / "results" / "nse"


def legacy_dir(data_dir: Path) -> Path:
    return data_dir / "raw" / "results" / "nse_legacy"


def _logger(path: Path) -> Callable[[str], None]:
    """Print a progress line and append it, timestamped, to a run log."""

    def say(m: str) -> None:
        _say(m)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a") as f:
            f.write(f"{datetime.now(IST):%Y-%m-%dT%H:%M:%S}\t{m}\n")

    return say


def _say(m: str) -> None:
    console.print(f"  [dim]{m}[/dim]")


def _report(title: str, rep: fetch.FetchReport, requests: int) -> None:
    t = Table(title=title, border_style="cyan")
    for c in ("fetched", "empty", "cached", "skipped", "failed", "blocked", "requests", "seconds"):
        t.add_column(c)
    t.add_row(
        *(str(len(x)) for x in (rep.fetched, rep.empty, rep.cached, rep.skipped, rep.failed, rep.blocked)),
        str(requests),
        f"{rep.seconds:.0f}",
    )
    console.print(t)
    for k, v in list(rep.failed.items())[:50]:
        console.print(f"[red]failed[/red] {k}: {v}")
    if len(rep.failed) > 50:
        console.print(f"[red]... {len(rep.failed) - 50} more failures[/red]")


def _exit(rep: fetch.FetchReport, tolerate: int = 0) -> None:
    if rep.blocked:
        console.print("[red]NSE blocked[/red]: stopped" if rep.aborted else "[yellow]some 403s or 429s[/yellow]")
        raise typer.Exit(2)
    if len(rep.failed) > tolerate:
        raise typer.Exit(1)


@app.command("fetch")
def results_fetch(
    symbols: Annotated[str | None, typer.Option("--symbols", "-s", help="Comma-separated NSE symbols")] = None,
    symbols_file: Annotated[Path | None, typer.Option("--symbols-file", help="One symbol per line")] = None,
    universe: Annotated[bool, typer.Option("--universe", help="Every symbol in NSE EQUITY_L.csv")] = False,
    limit: Annotated[int | None, typer.Option("--limit", help="First N symbols only")] = None,
    shard: Annotated[str | None, typer.Option("--shard", help="K/N: every Nth symbol from offset K, for a rotating refresh")] = None,
    days: Annotated[int | None, typer.Option("--days", help="Range mode: filings created in the last N days, all symbols")] = None,
    from_date: Annotated[str | None, typer.Option("--from", help="Range mode start YYYY-MM-DD")] = None,
    to_date: Annotated[str | None, typer.Option("--to", help="Range mode end YYYY-MM-DD (default today IST)")] = None,
    refresh: Annotated[bool, typer.Option("--refresh", help="Refetch symbols or windows already cached")] = False,
    max_age_days: Annotated[float | None, typer.Option("--max-age-days", help="Refetch a symbol whose cache is older than this")] = None,
    sleep: Annotated[float, typer.Option("--sleep", help="Minimum seconds between NSE requests")] = 2.0,
    max_blocked: Annotated[int, typer.Option("--max-blocked", help="Stop after this many symbols in a row end in 403 or 429")] = 1,
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
) -> None:
    """Fetch the Integrated Filing (Financials) listing into the raw cache.

    Symbol mode (--symbols, --symbols-file, --universe) pulls each company's
    full Integrated Filing history. Range mode (--days, or --from/--to) pulls
    every filing created in the window, one paginated call per month.
    Exit 2 when NSE blocks, 1 when anything else failed.
    """
    raw = raw_dir(data_dir)
    c = fetch.client(sleep, raw / "requests.log")
    range_mode = days is not None or from_date is not None
    picked = symbols or symbols_file or universe
    if range_mode == bool(picked):
        raise typer.BadParameter("give either symbols (--symbols, --symbols-file, --universe) or a range (--days, --from)")
    today = datetime.now(IST).date()
    if range_mode:
        end = _parse_date(to_date) if to_date else today
        start = _parse_date(from_date) if from_date else end - timedelta(days=days or 0)
        if end < start:
            raise typer.BadParameter("--to must be on or after --from")
        rep = fetch.fetch_range(c, start, end, raw, today=today, refresh=refresh, progress=_say)
    else:
        syms: list[str] = []
        if symbols:
            syms += [s.strip().upper() for s in symbols.split(",") if s.strip()]
        if symbols_file:
            syms += [ln.strip().upper() for ln in symbols_file.read_text().splitlines() if ln.strip() and not ln.startswith("#")]
        if universe:
            found, blocked = _equity_lists(data_dir, sleep)
            lists = [p for p in found if p.name == "EQUITY_L.csv"]
            if not lists:
                console.print("[red]no EQUITY_L.csv[/red]")
                raise typer.Exit(2 if blocked else 1)
            syms += universe_symbols(lists[0])
        syms = list(dict.fromkeys(syms))
        if shard:
            k, n = _shard(shard)
            syms = syms[k::n]
        syms = syms[: limit or None]
        console.print(f"results fetch: {len(syms)} symbols, {sleep}s gap")
        rep = fetch.fetch_symbols(
            c, syms, raw, refresh=refresh, max_age_days=max_age_days, max_blocked=max_blocked, progress=_say
        )
    _report("results fetch", rep, c.requests)
    _exit(rep)


def wanted(filings: list[dict], known: set[str]) -> tuple[list[fetch.Wanted], int]:
    """Filings whose XBRL still needs a download, newest first. Returns (wanted, insurers skipped)."""
    out, insurers = [], 0
    for f in filings:
        url = f["xbrl_url"]
        if not url:
            continue
        if f["format"] == "insurer":
            insurers += 1
            continue
        if f["filing_id"] in known:
            continue
        out.append(fetch.Wanted(url=url, created=f["created_at"], key=f["filing_id"]))
    out.sort(key=lambda w: w.created or datetime.min, reverse=True)
    return out, insurers


def known_filings(out_root: Path) -> set[str]:
    p = store.filings_path(out_root)
    if not p.exists():
        return set()
    df = pl.read_parquet(p, columns=["filing_id", "status"])
    return set(df.filter(pl.col("status") == "ok")["filing_id"].to_list())


@app.command("download")
def results_download(
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
    out_dir: Annotated[Path | None, typer.Option("--out-dir", help="Publishable root (default <data-dir>/out)")] = None,
    sleep: Annotated[float, typer.Option("--sleep", help="Minimum seconds between archive requests")] = 1.5,
    max_files: Annotated[int | None, typer.Option("--max-files", help="Download at most this many XBRL files")] = None,
    max_blocked: Annotated[int, typer.Option("--max-blocked", help="Stop after this many 403s or 429s in a row")] = 1,
    symbols: Annotated[str | None, typer.Option("--symbols", "-s", help="Only these comma-separated symbols")] = None,
    tolerate: Annotated[int, typer.Option("--tolerate", help="Exit 0 with up to this many non-403 failures (dead links)")] = 0,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Count what would be downloaded, fetch nothing")] = False,
) -> None:
    """Download XBRL for every cached listing record not yet archived or already built.

    Archive: `<data-dir>/raw/results/nse/xbrl/<YYYY-MM>/<file>.zst` (private).
    Insurer filings are skipped. Exit 2 when NSE blocks, 1 when more than
    `--tolerate` files failed otherwise.
    """
    raw = raw_dir(data_dir)
    filings = listing.read_raw(raw)
    if symbols:
        keep = {x.strip().upper() for x in symbols.split(",") if x.strip()}
        filings = [f for f in filings if f["symbol"] in keep]
    known = known_filings(out_dir or data_dir / "out")
    todo, insurers = wanted(filings, known)
    have = fetch.archived(raw)
    missing = [w for w in todo if fetch.xbrl_name(w.url) not in have]
    console.print(
        f"results download: {len(filings)} listed, {insurers} insurer skipped, {len(known)} already built, "
        f"{len(todo) - len(missing)} archived, {len(missing)} to fetch at {sleep}s gap"
    )
    if dry_run:
        return
    c = fetch.client(sleep, raw / "requests.log", xbrl=True)
    rep = fetch.download(c, missing, raw, max_files=max_files, max_blocked=max_blocked, progress=_say)
    _report("results download", rep, c.requests)
    _exit(rep, tolerate)


@app.command("fetch-legacy")
def results_fetch_legacy(
    from_date: Annotated[str | None, typer.Option("--from", help="First filing date YYYY-MM-DD (default 2018-05-01, the first XBRL)")] = None,
    to_date: Annotated[str | None, typer.Option("--to", help="Last filing date YYYY-MM-DD (default today IST)")] = None,
    symbols: Annotated[str | None, typer.Option("--symbols", "-s", help="Full history of these comma-separated symbols instead of a range")] = None,
    refresh: Annotated[bool, typer.Option("--refresh", help="Refetch months or symbols already cached")] = False,
    sleep: Annotated[float, typer.Option("--sleep", help="Minimum seconds between NSE requests")] = 2.0,
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
) -> None:
    """Fetch the pre-2025 results listing (periods up to Dec 2024) into raw/results/nse_legacy.

    Two calls per month, quarterly and annual. Resumable: settled months are
    reused. Stops at the first 403 or 429 with exit 2.
    """
    raw = legacy_dir(data_dir)
    say = _logger(raw / "run.log")
    c = legacy.client(sleep, raw / "requests.log")
    if symbols:
        syms = list(dict.fromkeys(x.strip().upper() for x in symbols.split(",") if x.strip()))
        rep = legacy.fetch_symbols(c, syms, raw, refresh=refresh, progress=say)
    else:
        today = datetime.now(IST).date()
        start = _parse_date(from_date) if from_date else legacy.FIRST_FILING
        end = _parse_date(to_date) if to_date else today
        if end < start:
            raise typer.BadParameter("--to must be on or after --from")
        rep = legacy.fetch_range(c, start, end, raw, today=today, refresh=refresh, progress=say)
    _report("results fetch-legacy", rep, c.requests)
    _exit(rep)


@app.command("download-legacy")
def results_download_legacy(
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
    out_dir: Annotated[Path | None, typer.Option("--out-dir", help="Publishable root (default <data-dir>/out)")] = None,
    sleep: Annotated[float, typer.Option("--sleep", help="Minimum seconds between archive requests")] = 1.0,
    max_files: Annotated[int | None, typer.Option("--max-files", help="Download at most this many XBRL files")] = None,
    symbols: Annotated[str | None, typer.Option("--symbols", "-s", help="Only these comma-separated symbols")] = None,
    year: Annotated[int | None, typer.Option("--year", help="Only filings broadcast in this calendar year")] = None,
    tolerate: Annotated[int, typer.Option("--tolerate", help="Exit 0 with up to this many failures other than 403 and 429 (dead links)")] = 0,
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Count what would be downloaded per year, fetch nothing")] = False,
) -> None:
    """Download the XBRL of every cached legacy filing, newest first.

    Resumable: files already archived or built are skipped. Progress goes to
    raw/results/nse_legacy/run.log and every request to requests.log. Stops
    at the first 403 or 429 with exit 2.
    """
    raw = legacy_dir(data_dir)
    filings = legacy.read_raw(raw)
    if symbols:
        keep = {x.strip().upper() for x in symbols.split(",") if x.strip()}
        filings = [f for f in filings if f["symbol"] in keep]
    if year:
        filings = [f for f in filings if f["broadcast_at"] and f["broadcast_at"].year == year]
    known = known_filings(out_dir or data_dir / "out")
    todo, _ = wanted([{**f, "created_at": f["broadcast_at"]} for f in filings], known)
    have = fetch.archived(raw)
    missing = [w for w in todo if fetch.xbrl_name(w.url) not in have]
    say = _logger(raw / "run.log")
    say(
        f"results download-legacy: {len(filings)} listed, {sum(not f['xbrl_url'] for f in filings)} without XBRL, "
        f"{len(todo) - len(missing)} archived, {len(missing)} to fetch at {sleep}s gap"
    )
    if dry_run:
        years = Counter(w.created.year if w.created else 0 for w in missing)
        for y, n in sorted(years.items()):
            console.print(f"{y}: {n}")
        return
    c = legacy.client(sleep, raw / "requests.log")
    rep = fetch.download(c, missing, raw, max_files=max_files, progress=say)
    say(f"done: {len(rep.fetched)} fetched, {len(rep.failed)} failed, blocked={bool(rep.blocked)}")
    _report("results download-legacy", rep, c.requests)
    _exit(rep, tolerate)


@app.command("build")
def results_build(
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
    out_dir: Annotated[Path | None, typer.Option("--out-dir", help="Publishable root (default <data-dir>/out)")] = None,
    symbol_history: Annotated[Path | None, typer.Option("--symbol-history", help="NSE symbol_history parquet (default <data-dir>/symbol_history/nse.parquet)")] = None,
    reparse: Annotated[bool, typer.Option("--reparse", help="Parse every archived filing again, not only new ones")] = False,
    with_legacy: Annotated[bool, typer.Option("--legacy/--no-legacy", help="Include the pre-2025 cache when it exists")] = True,
) -> None:
    """Parse archived XBRL for cached listing records and upsert both output files.

    `<out>/fundamentals/results/nse.parquet`: one row per filing and period
    (quarter, plus year-to-date where filed), every version kept.
    `<out>/fundamentals/results/nse_filings.parquet`: one row per listing
    record with its parse status (legacy: per XBRL file). Both eras go into the same files.
    """
    from pipeline.events.store import load_isin_ref
    from pipeline.results import build

    out_root = out_dir or data_dir / "out"
    sh = symbol_history or data_dir / "symbol_history" / "nse.parquet"
    if not sh.exists():
        console.print(f"[yellow]no symbol history at {sh}[/yellow]: ISIN only from XBRL and current lists")
    lists = sorted((data_dir / "raw" / "ref").glob("*EQUITY_L.csv"))
    hist, current = load_isin_ref(sh, lists)
    res = build.run(raw_dir(data_dir), out_root, hist, current, reparse=reparse, legacy_raw=legacy_dir(data_dir) if with_legacy else None, progress=_say)
    t = Table(title=f"results build: {res.rows_before:,} -> {res.facts.height:,} rows", border_style="cyan")
    t.add_column("check")
    t.add_column("value")
    for k, v in store.quality(res.facts, res.filings).items():
        t.add_row(k, str(v))
    console.print(t)
    console.print(f"-> {store.out_path(out_root)}")


def register(root: typer.Typer) -> None:
    root.add_typer(app)
