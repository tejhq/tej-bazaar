"""CLI: `tej-bazaar shareholding fetch` and `tej-bazaar shareholding build`."""

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from pipeline.shareholding import fetch, parse, store

IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_DIR = Path("data/fundamentals")
console = Console()

app = typer.Typer(
    name="shareholding",
    help="NSE shareholding pattern summary (promoter, public, DR, employee trusts) from Dec 2015. Private bucket only.",
    no_args_is_help=True,
)


def raw_dir(data_dir: Path) -> Path:
    return data_dir / "raw" / "shareholding" / "nse"


def _parse_date(s: str) -> date:
    try:
        return date.fromisoformat(s)
    except ValueError as e:
        raise typer.BadParameter(f"date must be YYYY-MM-DD ({e})") from e


def _shard(s: str) -> tuple[int, int]:
    try:
        k, n = (int(x) for x in s.split("/"))
    except ValueError as e:
        raise typer.BadParameter("--shard must look like K/N") from e
    if n < 1 or not 0 <= k < n:
        raise typer.BadParameter("--shard needs 0 <= K < N")
    return k, n


def universe_symbols(path: Path) -> list[str]:
    with path.open(newline="") as f:
        rows = list(csv.reader(f))
    if not rows:
        return []
    head = [c.strip().upper() for c in rows[0]]
    i = head.index("SYMBOL")
    return sorted({r[i].strip() for r in rows[1:] if len(r) > i and r[i].strip()})


def _equity_lists(data_dir: Path, sleep: float) -> tuple[list[Path], bool]:
    from pipeline.events.client import NseBlockedError, NseClient, NseFetchError
    from pipeline.events.sources import refresh_equity_lists

    client = NseClient(min_interval=sleep, log_path=raw_dir(data_dir) / "requests.log")
    try:
        return refresh_equity_lists(client, data_dir / "raw"), False
    except NseFetchError as e:
        console.print(f"[yellow]equity lists unavailable[/yellow]: {e}")
        return list((data_dir / "raw" / "ref").glob("*EQUITY_L.csv")), isinstance(e, NseBlockedError)


@app.command("fetch")
def shareholding_fetch(
    symbols: Annotated[str | None, typer.Option("--symbols", "-s", help="Comma-separated NSE symbols")] = None,
    symbols_file: Annotated[Path | None, typer.Option("--symbols-file", help="One symbol per line")] = None,
    universe: Annotated[bool, typer.Option("--universe", help="Every symbol in NSE EQUITY_L.csv")] = False,
    limit: Annotated[int | None, typer.Option("--limit", help="First N symbols only")] = None,
    shard: Annotated[str | None, typer.Option("--shard", help="K/N: every Nth symbol from offset K, for a rotating refresh")] = None,
    days: Annotated[int | None, typer.Option("--days", help="Range mode: filings submitted in the last N days, all symbols")] = None,
    from_date: Annotated[str | None, typer.Option("--from", help="Range mode start YYYY-MM-DD")] = None,
    to_date: Annotated[str | None, typer.Option("--to", help="Range mode end YYYY-MM-DD (default today IST)")] = None,
    refresh: Annotated[bool, typer.Option("--refresh", help="Refetch symbols or windows already cached")] = False,
    max_age_days: Annotated[float | None, typer.Option("--max-age-days", help="Refetch a symbol whose cache is older than this")] = None,
    sleep: Annotated[float, typer.Option("--sleep", help="Minimum seconds between NSE requests")] = 2.0,
    max_blocked: Annotated[int, typer.Option("--max-blocked", help="Stop after this many symbols in a row end in 403")] = 3,
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
) -> None:
    """Fetch the NSE shareholding listing into the raw cache. Resumable: cached symbols are skipped.

    Symbol mode (--symbols, --symbols-file, --universe) pulls each company's full
    history. Range mode (--days, or --from/--to) pulls every filing submitted in
    the window across symbols, one request per month: the daily update.
    Exit 2 when NSE blocks, 1 when anything else failed.
    """
    raw = raw_dir(data_dir)
    client = fetch.ShpClient(min_gap=sleep, log_path=raw / "requests.log")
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
        rep = fetch.fetch_range(client, start, end, raw, today=today, refresh=refresh, progress=lambda m: console.print(f"  [dim]{m}[/dim]"))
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
        console.print(f"shareholding fetch: {len(syms)} symbols, {sleep}s gap")
        rep = fetch.fetch_symbols(
            client, syms, raw, refresh=refresh, max_age_days=max_age_days, max_blocked=max_blocked,
            progress=lambda m: console.print(f"  [dim]{m}[/dim]"),
        )
    t = Table(title="shareholding fetch", border_style="cyan")
    for c in ("fetched", "empty", "cached", "failed", "blocked", "requests", "seconds"):
        t.add_column(c)
    t.add_row(*(str(len(x)) for x in (rep.fetched, rep.empty, rep.cached, rep.failed, rep.blocked)), str(client.requests), f"{rep.seconds:.0f}")
    console.print(t)
    for k, v in rep.failed.items():
        console.print(f"[red]failed[/red] {k}: {v}")
    if rep.blocked:
        console.print("[red]NSE blocked[/red]: stopped" if rep.aborted else "[yellow]some 403s[/yellow]")
        raise typer.Exit(2)
    if rep.failed:
        raise typer.Exit(1)


@app.command("build")
def shareholding_build(
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/ parquet")] = DEFAULT_DIR,
    out_dir: Annotated[Path | None, typer.Option("--out-dir", help="Publishable root (default <data-dir>/out)")] = None,
    symbol_history: Annotated[Path | None, typer.Option("--symbol-history", help="NSE symbol_history parquet (default <data-dir>/symbol_history/nse.parquet)")] = None,
) -> None:
    """Parse every cached listing and upsert into `<out>/fundamentals/shareholding/nse.parquet`.

    One row per symbol and period end, latest broadcast winning. Missing ISINs
    come from symbol_history at the period end, then the current NSE listing.
    """
    from pipeline.events.store import load_isin_ref

    out_root = out_dir or data_dir / "out"
    sh = symbol_history or data_dir / "symbol_history" / "nse.parquet"
    if not sh.exists():
        console.print(f"[yellow]no symbol history at {sh}[/yellow]: ISIN only from the listing and current lists")
    lists = sorted((data_dir / "raw" / "ref").glob("*EQUITY_L.csv"))
    hist, current = load_isin_ref(sh, lists)
    new = store.frame(parse.parse_raw(raw_dir(data_dir)))
    path = store.out_path(out_root)
    before, merged = store.merge(path, new, hist, current)
    store.write(merged, path)
    q = store.quality(merged)
    t = Table(title=f"shareholding build: {before:,} -> {merged.height:,} rows", border_style="cyan")
    t.add_column("check")
    t.add_column("value")
    for k, v in q.items():
        t.add_row(k, str(v))
    console.print(t)
    console.print(f"-> {path}")


def register(root: typer.Typer) -> None:
    root.add_typer(app)
