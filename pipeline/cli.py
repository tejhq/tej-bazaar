"""tej-bazaar CLI: ingest, adjust, derive, publish NSE/BSE EOD data.

Commands:
    tej-bazaar fetch DATE [--exchange NSE|BSE|both]
    tej-bazaar backfill --from D --to D [--exchange NSE|BSE|both]
    tej-bazaar delivery backfill --from D --to D [--exchange NSE|BSE|both] [--sleep SECONDS]
    tej-bazaar fo backfill --from D --to D [--sleep SECONDS]
    tej-bazaar events fetch [--dataset deals|insider|sast|pledges|all] [--from D] [--to D] [--data-dir PATH]
    tej-bazaar events refresh [--dataset ...] [--days 7] [--from-r2 --bucket B]
    tej-bazaar info [--data-dir PATH]
    tej-bazaar actions fetch (--year YYYY | --from D --to D) [--exchange NSE|BSE|both]
    tej-bazaar actions adjust (--year YYYY | --all-years) [--exchange NSE|BSE|both]
    tej-bazaar symbol-history build [--exchange NSE|BSE|both]
    tej-bazaar metrics build (--year YYYY | --all-years) [--exchange NSE|BSE|both]
    tej-bazaar reconcile --from D --to D (-s SYM1,SYM2 | --top N) [--exchange NSE|BSE]
    tej-bazaar publish [--repo REPO] [--data-dir PATH] [--dry-run]
    tej-bazaar indices-snapshot [--data-dir PATH] [--raw-dir PATH]
    tej-bazaar indices-build [--since D] [--data-dir PATH] [--raw-dir PATH]
    tej-bazaar shareholding fetch (--symbols A,B | --universe | --days N) [--data-dir PATH]
    tej-bazaar shareholding build [--data-dir PATH]
    tej-bazaar results fetch (--symbols A,B | --universe | --days N) [--data-dir PATH]
    tej-bazaar results download [--data-dir PATH]
    tej-bazaar results fetch-legacy [--from D] [--to D] [--data-dir PATH]
    tej-bazaar results download-legacy [--sleep S] [--year Y] [--data-dir PATH]
    tej-bazaar results build [--data-dir PATH]
    tej-bazaar version
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Annotated, Any, Iterable, Optional

import polars as pl
import typer
from rich.console import Console
from rich.panel import Panel
from rich.progress import (
    BarColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
)
from rich.table import Table
from rich.text import Text

from pipeline import __version__, holidays
from pipeline.actions import (
    ActionsFetchError,
    back_adjust,
    compute_action_factors_with_audit,
    fill_missing_action_isins,
    fetch_bse_actions,
    fetch_nse_actions,
    load_bse_scrip_to_isin,
    parse_actions,
    resolve_isin_via_symbol_history,
    to_polars as actions_to_polars,
)
from pipeline.delivery import fetch_bse_delivery, fetch_nse_delivery, parse_mto, parse_scbseall
from pipeline.fetch import (
    BhavcopyFetchError,
    BhavcopyNotFoundError,
    fetch_bse,
    fetch_nse,
)
from pipeline.fo import FO_KEY, fetch_nse_fo, fo_csv_name, parse_fo
from pipeline.fo_recent import fo_recent, is_current, write_fo_futures, write_fo_months
from pipeline.fo_stats import compute_fo_stats
from pipeline.results.commands import register as register_results
from pipeline.shareholding.commands import register as register_shareholding

FO_STATS_COLS = [
    "date", "instrument", "symbol", "expiry", "strike", "option_type", "close",
    "settle_price", "contracts", "open_interest", "oi_change", "underlying",
]
from pipeline.fo_greeks import compute_fo_greeks, expiry_iv
from pipeline.unusual import compute_unusual
from pipeline.parse import parse_bhavcopy
from pipeline.hf_stage import StageError, hf_cutoff, stage_for_hf
from pipeline.indices.commands import register as register_indices
from pipeline.publish import DEFAULT_REPO_ID, PublishError, publish_to_hf
from pipeline.publish_r2 import DEFAULT_BUCKET as DEFAULT_R2_BUCKET
from pipeline.publish_r2 import PublishError as PublishR2Error
from pipeline.publish_r2 import prune_r2_prefix, publish_to_r2, pull_from_r2
from pipeline.push import Exchange, partition_path, write_partitioned
from pipeline.actions.schema import ACTION_SCHEMA
from pipeline.reconcile import (
    YahooFetchError,
    fetch_yahoo_adjusted,
    reconcile_symbol,
    summarize,
)
from pipeline.metrics import compute_returns, compute_rolling
from pipeline.symbol_history import build_symbol_history
from pipeline.transform import transform

DEFAULT_RAW_DIR = Path("data/raw")
DEFAULT_OUT_DIR = Path("data/out")
IST = timezone(timedelta(hours=5, minutes=30))
DEFAULT_ACTIONS_CACHE_DIR = Path("data/raw/actions")
DEFAULT_ACTIONS_OUT_DIR = Path("data/out/actions")
DEFAULT_PRICES_ADJUSTED_DIR = Path("data/out/prices_adjusted")
DEFAULT_SYMBOL_HISTORY_DIR = Path("data/out/symbol_history")
DEFAULT_METRICS_DIR = Path("data/out/metrics")
DEFAULT_UNIVERSE_DIR = Path("data/out/universe")
DEFAULT_DELIVERY_OUT_DIR = Path("data/out/delivery")
DEFAULT_FO_OUT_DIR = Path("data/out/fo")


class ExchangeChoice(str, Enum):
    NSE = "NSE"
    BSE = "BSE"
    BOTH = "both"


def _read_bhavcopy_mixed(paths: Iterable[Path | str]) -> pl.DataFrame:
    """Read bhavcopy parquet that may mix daily files and year rollups.

    Rollups carry `year`/`month` as REAL columns (written by `compact` so
    rollup-only queries can still filter on them) while daily files keep
    them only in the hive path. Feeding that mixed set to one
    `pl.read_parquet([...])` or a plain `pl.concat` trips polars'
    uniform-schema check (SchemaError / ShapeError: width 16 vs 14).
    Normalise per-file: drop year/month, then concat relaxed.
    """
    frames = []
    for p in paths:
        f = pl.read_parquet(p, hive_partitioning=False)
        for col in ("year", "month"):
            if col in f.columns:
                f = f.drop(col)
        frames.append(f)
    return pl.concat(frames, how="vertical_relaxed")


def _action_isins(actions_dir: Path | None, ex: str) -> pl.DataFrame | None:
    if actions_dir is None:
        return None
    files = sorted(actions_dir.glob(f"{ex.lower()}_*.parquet"))
    if not files:
        return None
    return pl.concat(
        [pl.read_parquet(f, columns=["symbol", "isin", "ex_date"]) for f in files],
        how="vertical_relaxed",
    )


def _isin_anchors_for(
    prices_root: Path, actions: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Symbol to ISIN map across the legacy cutover, from all years on disk.

    Only (date, symbol, isin) are read, so this is cheap even over 16 years.
    ``actions`` also anchors symbols that stopped trading before the cutover.
    """
    from pipeline.isin_backfill import isin_anchors

    files = sorted(prices_root.rglob("*.parquet"))
    if not files:
        return pl.DataFrame(schema={"symbol": pl.Utf8, "isin": pl.Utf8})
    frames = [
        pl.read_parquet(f, columns=["date", "symbol", "isin"], hive_partitioning=False)
        for f in files
    ]
    return isin_anchors(pl.concat(frames, how="vertical_relaxed"), actions)


def _price_years_on_disk(prices_root: Path) -> list[int]:
    """Years present under a per-exchange price tree, rollups included.

    Globbing `year=*/month=*/*.parquet` misses years that exist only as a
    compacted rollup (`year=YYYY/<ex>_YYYY.parquet`), which after the
    daily cron's prune step is EVERY year. Walk all parquet and parse the
    `year=` path segment instead.
    """
    return sorted({
        int(seg.split("=", 1)[1])
        for p in prices_root.rglob("*.parquet")
        for seg in p.parts
        if seg.startswith("year=")
    })


BANNER = r"""
████████╗███████╗     ██╗  ██████╗  █████╗ ███████╗ █████╗  █████╗ ██████╗
╚══██╔══╝██╔════╝     ██║  ██╔══██╗██╔══██╗╚══███╔╝██╔══██╗██╔══██╗██╔══██╗
   ██║   █████╗       ██║  ██████╔╝███████║  ███╔╝ ███████║███████║██████╔╝
   ██║   ██╔══╝  ██   ██║  ██╔══██╗██╔══██║ ███╔╝  ██╔══██║██╔══██║██╔══██╗
   ██║   ███████╗╚█████╔╝  ██████╔╝██║  ██║███████╗██║  ██║██║  ██║██║  ██║
   ╚═╝   ╚══════╝ ╚════╝   ╚═════╝ ╚═╝  ╚═╝╚══════╝╚═╝  ╚═╝╚═╝  ╚═╝╚═╝  ╚═╝
"""

console = Console()
app = typer.Typer(
    name="tej-bazaar",
    help="Free, open EOD market data for India, NSE and BSE.",
    add_completion=False,
    rich_markup_mode="rich",
    no_args_is_help=True,
)


def _banner() -> None:
    console.print(Text(BANNER, style="bold cyan"))
    console.print(
        Panel.fit(
            f"[bold]tej-bazaar[/bold] [dim]v{__version__}[/dim]\n"
            "[dim]EOD bhavcopy → parquet pipeline[/dim]",
            border_style="cyan",
        )
    )


def _parse_date(s: str) -> date:
    try:
        return datetime.strptime(s, "%Y-%m-%d").date()
    except ValueError as e:
        raise typer.BadParameter(f"date must be YYYY-MM-DD ({e})") from e


def _load_adjusted_and_actions(
    ex: str, adjusted_dir: Path, actions_dir: Path
) -> tuple[pl.DataFrame | None, pl.DataFrame | None]:
    """Read one exchange's adjusted closes and its actions, or (None, None) when it has no prices."""
    ex = ex.lower()
    prices = sorted(adjusted_dir.glob(f"{ex}_*.parquet"))
    if not prices:
        return None, None
    cols = ["date", "symbol", "isin", "close", "adj_close"]
    adjusted = pl.concat([pl.read_parquet(p, columns=cols) for p in prices])
    acts = sorted(actions_dir.glob(f"{ex}_*.parquet"))
    actions = pl.concat([pl.read_parquet(p) for p in acts]) if acts else None
    return adjusted, actions


def _exchanges(choice: ExchangeChoice) -> list[str]:
    if choice == ExchangeChoice.BOTH:
        return ["NSE", "BSE"]
    return [choice.value]


def _fetch_one(exchange: str, d: date, raw_dir: Path) -> Path:
    sub = raw_dir / exchange.lower()
    if exchange == "NSE":
        return fetch_nse(d, sub)
    return fetch_bse(d, sub)


def _run_one(
    exchange: str,
    d: date,
    raw_dir: Path,
    out_dir: Path,
    progress: Progress,
    task_id,
) -> tuple[Path, int] | None:
    """Run pipeline for a single (exchange, date). Returns (path, row_count) or None."""
    tag = f"[cyan]{exchange}[/cyan]"
    progress.update(task_id, description=f"{tag} fetch     {d}")
    csv_path = _fetch_one(exchange, d, raw_dir)

    progress.update(task_id, description=f"{tag} parse     {d}")
    df = parse_bhavcopy(csv_path)

    progress.update(task_id, description=f"{tag} transform {d}")
    df = transform(df, exchange=exchange)  # type: ignore[arg-type]

    progress.update(task_id, description=f"{tag} write     {d}")
    paths = write_partitioned(df, out_dir, exchange)  # type: ignore[arg-type]
    return (paths[0], df.height) if paths else None


@app.command()
def fetch(
    date_str: Annotated[
        str,
        typer.Argument(help="Trading date in YYYY-MM-DD format", metavar="DATE"),
    ],
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to fetch", case_sensitive=False),
    ] = ExchangeChoice.NSE,
    raw_dir: Annotated[
        Path, typer.Option("--raw-dir", help="Directory for downloaded CSVs")
    ] = DEFAULT_RAW_DIR,
    out_dir: Annotated[
        Path, typer.Option("--out-dir", help="Directory for output parquet")
    ] = DEFAULT_OUT_DIR,
) -> None:
    """Run the full pipeline for a single trading [bold]DATE[/bold]."""
    _banner()
    d = _parse_date(date_str)
    exchanges = _exchanges(exchange)

    results: list[tuple[str, Path, int]] = []
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}"),
        BarColumn(bar_width=30),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("starting", total=len(exchanges))
        for ex in exchanges:
            try:
                result = _run_one(ex, d, raw_dir, out_dir, progress, task)
            except BhavcopyNotFoundError as e:
                console.print(f"[yellow]skip[/yellow] {ex} {d}: {e}")
                progress.advance(task)
                continue
            except BhavcopyFetchError as e:
                console.print(f"[red]error[/red] {ex} {d}: {e}")
                raise typer.Exit(code=1) from e
            progress.advance(task)
            if result is None:
                console.print(f"[yellow]{ex} {d}: no rows after transform[/yellow]")
                continue
            path, rows = result
            results.append((ex, path, rows))

    if not results:
        return
    body = "\n".join(
        f"[green]✔[/green] [bold]{ex}[/bold]  {rows} rows  [dim]→ {path}[/dim]"
        for ex, path, rows in results
    )
    console.print(Panel.fit(body, border_style="green"))


@app.command()
def backfill(
    from_date: Annotated[str, typer.Option("--from", help="Start date YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to", help="End date YYYY-MM-DD (inclusive)")],
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to backfill", case_sensitive=False),
    ] = ExchangeChoice.NSE,
    raw_dir: Annotated[Path, typer.Option("--raw-dir")] = DEFAULT_RAW_DIR,
    out_dir: Annotated[Path, typer.Option("--out-dir")] = DEFAULT_OUT_DIR,
    skip_existing: Annotated[
        bool,
        typer.Option(
            "--skip-existing/--overwrite",
            help="Skip dates whose parquet already exists",
        ),
    ] = True,
) -> None:
    """Run pipeline over a date range. Non-trading days are skipped."""
    _banner()
    start = _parse_date(from_date)
    end = _parse_date(to_date)
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")

    exchanges = _exchanges(exchange)
    sessions = holidays.trading_days_between(start, end, "NSE")  # NSE+BSE share calendar
    console.print(
        f"[bold]{len(sessions)}[/bold] trading days × {len(exchanges)} exchange(s) "
        f"in [cyan]{start}[/cyan] → [cyan]{end}[/cyan]"
    )

    counts = {ex: {"ok": 0, "skipped": 0, "failed": 0} for ex in exchanges}
    total = len(sessions) * len(exchanges)
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}"),
        BarColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("backfill", total=total)
        for d in sessions:
            for ex in exchanges:
                existing = partition_path(out_dir, ex, d)  # type: ignore[arg-type]
                if skip_existing and existing.exists():
                    counts[ex]["skipped"] += 1
                    progress.update(task, advance=1, description=f"[dim]skip[/dim]    {ex} {d}")
                    continue
                try:
                    _run_one(ex, d, raw_dir, out_dir, progress, task)
                    counts[ex]["ok"] += 1
                except BhavcopyNotFoundError:
                    counts[ex]["skipped"] += 1
                except BhavcopyFetchError as e:
                    counts[ex]["failed"] += 1
                    console.print(f"  [red]fail[/red] {ex} {d}: {e}")
                except Exception as e:  # noqa: BLE001  # keep loop alive on any per-day error
                    counts[ex]["failed"] += 1
                    console.print(f"  [red]error[/red] {ex} {d}: {type(e).__name__}: {e}")
                progress.update(task, advance=1)

    summary = Table(title="backfill summary", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Written", justify="right", style="green")
    summary.add_column("Skipped", justify="right", style="yellow")
    summary.add_column("Failed", justify="right", style="red")
    for ex in exchanges:
        c = counts[ex]
        summary.add_row(ex, str(c["ok"]), str(c["skipped"]), str(c["failed"]))
    console.print(summary)


@app.command("check-sessions")
def check_sessions(
    from_date: Annotated[str, typer.Option("--from", help="Start date YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to", help="End date YYYY-MM-DD (inclusive)")],
    prices_dir: Annotated[Path, typer.Option("--prices-dir")] = DEFAULT_OUT_DIR,
    due_hour: Annotated[
        int,
        typer.Option(
            "--due-hour",
            help="IST hour by which a session's bhavcopy is expected (NSE lands ~18:00)",
        ),
    ] = 20,
    published: Annotated[
        Optional[str],
        typer.Option(
            "--published",
            help="Latest trading date already in the product; sessions up to it count as present",
        ),
    ] = None,
    now: Annotated[
        Optional[str],
        typer.Option("--now", help="Override the current IST time, YYYY-MM-DDTHH:MM, for tests"),
    ] = None,
    grace: Annotated[
        int,
        typer.Option(
            "--grace",
            help="Trading days a session may stay missing past its due hour with only a warning",
        ),
    ] = 0,
) -> None:
    """Fail if a trading session in the range is missing past its due hour.

    A day with no parquet is ambiguous: holiday, bhavcopy not out yet, already
    published, or the publisher is broken. The exchange calendar settles the
    first, the due hour the second, `--published` the third, so what is left is
    a real failure worth an alert. Nothing here reads the wall-clock date to
    decide what should exist, which is what let two sessions go missing behind
    a green run.

    With `--grace N` a missing session only emits a `::warning::` until the
    due hour N trading days later, then fails. The delivery job uses this: a
    late delivery file must not fail the run, but a source that stays broken must.
    Days inside a year rollup count as present, as do daily files.
    """
    _banner()
    start = _parse_date(from_date)
    end = _parse_date(to_date)
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")

    at = datetime.strptime(now, "%Y-%m-%dT%H:%M") if now else datetime.now(IST).replace(tzinfo=None)
    have = _dates_on_disk(prices_dir)
    already = _parse_date(published) if published else None

    sessions = holidays.trading_days_between(start, end, "NSE")
    table = Table(title=f"sessions {start} to {end}", border_style="cyan")
    table.add_column("Session", style="bold")
    table.add_column("Bhavcopy")
    late: list[date] = []
    waiting: list[tuple[date, date]] = []
    unlisted: list[date] = []
    for d in sessions:
        if d in have:
            table.add_row(d.isoformat(), "[green]fetched[/green]")
            continue
        if already and d <= already:
            table.add_row(d.isoformat(), "[green]published[/green]")
            continue
        fails_on = d
        if grace:
            # The grace-th session after d; a week per session is ample.
            fails_on = holidays.trading_days_between(d + timedelta(days=1), d + timedelta(days=7 * grace), "NSE")[grace - 1]
        due = datetime.combine(d, datetime.min.time()).replace(hour=due_hour)
        if not holidays.is_listed(d) and at >= due:
            table.add_row(d.isoformat(), "[yellow]missing, no holiday list for this year[/yellow]")
            unlisted.append(d)
        elif not holidays.is_listed(d):
            table.add_row(d.isoformat(), "[yellow]not published yet[/yellow]")
        elif at >= datetime.combine(fails_on, datetime.min.time()).replace(hour=due_hour):
            table.add_row(d.isoformat(), "[red]missing, past due[/red]")
            late.append(d)
        elif at >= due:
            table.add_row(d.isoformat(), f"[yellow]missing, fails from {fails_on}[/yellow]")
            waiting.append((d, fails_on))
        else:
            table.add_row(d.isoformat(), "[yellow]not published yet[/yellow]")
    if not sessions:
        table.add_row("none", "no trading day in range")
    console.print(table)

    if (at.year, at.month) >= (holidays.LAST_LISTED_YEAR, 12):
        print(f"::warning::pipeline/nse_calendar.py lists holidays to {holidays.LAST_LISTED_YEAR}. "
              "Add the next year from NSE's holiday circular.")
    for d in unlisted:
        print(f"::warning::{d} missing under {prices_dir}, and {d.year} has no holiday list "
              "in pipeline/nse_calendar.py, so this cannot fail the run. Add it.")
    for d, fails_on in waiting:
        print(f"::warning::{d} missing under {prices_dir}; "
              f"fails if still missing at {due_hour}:00 IST on {fails_on}")
    if late:
        days = ", ".join(d.isoformat() for d in late)
        console.print(f"[red]missing past due:[/red] {days}")
        raise typer.Exit(1)
    console.print("[green]every due session is present[/green]")


@app.command()
def info(
    data_dir: Annotated[Path, typer.Option("--data-dir")] = DEFAULT_OUT_DIR,
) -> None:
    """Show what data is currently on disk."""
    _banner()
    if not data_dir.exists():
        console.print(f"[yellow]no data directory at[/yellow] {data_dir}")
        return

    table = Table(title="Local parquet inventory", border_style="cyan")
    table.add_column("Exchange", style="bold")
    table.add_column("Files", justify="right")
    table.add_column("Earliest")
    table.add_column("Latest")
    table.add_column("Total size", justify="right")

    for ex_dir in sorted(p for p in data_dir.iterdir() if p.is_dir()):
        files = sorted(ex_dir.rglob("*.parquet"))
        if not files:
            continue
        dates = [_date_from_path(p) for p in files]
        size_mb = sum(p.stat().st_size for p in files) / 1024 / 1024
        table.add_row(
            ex_dir.name.upper(),
            str(len(files)),
            min(dates).isoformat(),
            max(dates).isoformat(),
            f"{size_mb:.2f} MB",
        )
    console.print(table)


@app.command("hf-stage")
def hf_stage(
    src: Annotated[Path, typer.Option("--src", help="Tree to copy")],
    dst: Annotated[Path, typer.Option("--dst", help="Staging dir for the HF upload")],
    as_of: Annotated[
        str | None, typer.Option("--as-of", help="YYYY-MM-DD, default today (UTC)")
    ] = None,
    removed_list: Annotated[
        Path | None,
        typer.Option(
            "--removed-list",
            help="Write the relative paths dropped from the stage, one per line",
        ),
    ] = None,
) -> None:
    """Copy a tree with every time series cut at the start of the previous month."""
    d = date.fromisoformat(as_of) if as_of else datetime.now(timezone.utc).date()
    cutoff = hf_cutoff(d)
    try:
        files, removed = stage_for_hf(src, dst, cutoff)
    except StageError as e:
        console.print(f"[red]hf-stage failed[/red]: {e}")
        raise typer.Exit(code=1) from e
    if removed_list is not None:
        removed_list.write_text("".join(f"{r}\n" for r in removed))
    console.print(
        f"staged {dst}: rows before {cutoff}, {len(files)} files, {len(removed)} dropped"
    )


@app.command()
def publish(
    data_dir: Annotated[
        Path, typer.Option("--data-dir", help="Local parquet root to push")
    ] = DEFAULT_OUT_DIR,
    repo: Annotated[
        str, typer.Option("--repo", help="HuggingFace dataset repo id")
    ] = DEFAULT_REPO_ID,
    message: Annotated[
        str | None,
        typer.Option("-m", "--message", help="Commit message"),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="List files, do not upload"),
    ] = False,
    delete_pattern: Annotated[
        list[str] | None,
        typer.Option(
            "--delete-pattern",
            help="Remote glob to delete when absent from this upload "
            "(repeatable, e.g. `nse/year=*/month=*`)",
        ),
    ] = None,
    card: Annotated[
        Path | None,
        typer.Option("--card", help="Dataset card to upload as the repo README.md"),
    ] = None,
) -> None:
    """Push partitioned parquet under DATA_DIR to a HuggingFace dataset repo."""
    _banner()
    try:
        result = publish_to_hf(
            data_dir,
            repo_id=repo,
            commit_message=message,
            dry_run=dry_run,
            delete_patterns=list(delete_pattern) if delete_pattern else None,
            card=card,
        )
    except PublishError as e:
        console.print(f"[red]publish failed[/red]: {e}")
        raise typer.Exit(code=1) from e

    mb = result.total_bytes / 1024 / 1024
    body = (
        f"[bold]repo[/bold]   {result.repo_id}\n"
        f"[bold]files[/bold]  {result.file_count}\n"
        f"[bold]size[/bold]   {mb:.2f} MB"
    )
    if dry_run:
        body += "\n[yellow]dry-run, nothing uploaded[/yellow]"
    elif result.commit_url:
        body += f"\n[dim]commit: {result.commit_url}[/dim]"
    console.print(Panel.fit(body, border_style="green" if not dry_run else "yellow"))


delivery_app = typer.Typer(
    name="delivery",
    help="Delivery quantity and delivery % per security, from NSE's MTO and BSE's SCBSEALL files.",
    no_args_is_help=True,
)
app.add_typer(delivery_app)


@delivery_app.command("backfill")
def delivery_backfill(
    from_date: Annotated[str, typer.Option("--from", help="Start date YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to", help="End date YYYY-MM-DD (inclusive)")],
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to backfill", case_sensitive=False),
    ] = ExchangeChoice.NSE,
    raw_dir: Annotated[Path, typer.Option("--raw-dir")] = DEFAULT_RAW_DIR,
    out_dir: Annotated[Path, typer.Option("--out-dir")] = DEFAULT_DELIVERY_OUT_DIR,
    prices_dir: Annotated[
        Path,
        typer.Option(
            "--prices-dir",
            help="Root of partitioned bhavcopy parquet; every date `nse/` or `bse/` has "
            "is fetched too",
        ),
    ] = DEFAULT_OUT_DIR,
    skip_existing: Annotated[
        bool,
        typer.Option(
            "--skip-existing/--overwrite",
            help="Skip dates whose parquet already exists",
        ),
    ] = True,
    sleep_between: Annotated[
        float,
        typer.Option(
            "--sleep", help="Seconds to wait between downloads (politeness to the exchanges)"
        ),
    ] = 1.0,
) -> None:
    """Fetch delivery positions over a date range into `<out-dir>/nse/` and `<out-dir>/bse/`.

    Works like `backfill`: non-trading days are skipped, a 404 (not published
    yet) counts as skipped, and no per-day failure stops the loop or fails the
    command. The days are the calendar's sessions plus every date that
    `<prices-dir>/<ex>/` has, so a session the calendar lacks is still
    fetched. A BSE day also needs that day's bhavcopy,
    from `<raw-dir>/bse/` or downloaded. NSE 2010 to 2026 is about 4,150
    files, roughly 90 minutes at the default `--sleep`; BSE from 2024-07-08
    is about 570 days of two files each, roughly 25 minutes.
    """
    _banner()
    start = _parse_date(from_date)
    end = _parse_date(to_date)
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")

    exchanges = _exchanges(exchange)
    if "NSE" in exchanges:
        _file_backfill(
            "delivery",
            start,
            end,
            out_dir=out_dir,
            prices_dir=prices_dir,
            skip_existing=skip_existing,
            sleep_between=sleep_between,
            cached=lambda d: (raw_dir / "nse" / f"MTO_{d:%d%m%Y}.DAT").exists(),
            load=lambda d: parse_mto(fetch_nse_delivery(d, raw_dir / "nse"), d),
        )
    if "BSE" in exchanges:
        _file_backfill(
            "delivery",
            start,
            end,
            exchange="BSE",
            out_dir=out_dir,
            prices_dir=prices_dir,
            skip_existing=skip_existing,
            sleep_between=sleep_between,
            cached=lambda d: all(p.exists() for p in _bse_delivery_files(d, raw_dir)),
            load=lambda d: _load_bse_delivery(d, raw_dir, sleep_between),
        )


def _bse_delivery_files(d: date, raw_dir: Path) -> tuple[Path, Path]:
    """A BSE day's SCBSEALL text file and bhavcopy, as cached under `<raw_dir>/bse/`."""
    sub = raw_dir / "bse"
    return sub / f"SCBSEALL{d:%d%m%Y}.TXT", sub / f"BhavCopy_BSE_CM_0_0_0_{d:%Y%m%d}_F_0000.csv"


def _load_bse_delivery(d: date, raw_dir: Path, sleep_between: float) -> pl.DataFrame:
    """One BSE day's delivery rows: SCBSEALL, then the bhavcopy naming its scrip codes.

    The bhavcopy is fetched only once SCBSEALL exists. The day loop waits
    before the day's first download; this waits again before the second.
    """
    both = not any(p.exists() for p in _bse_delivery_files(d, raw_dir))
    scbseall = fetch_bse_delivery(d, raw_dir / "bse")
    if both:
        time.sleep(sleep_between)
    return parse_scbseall(scbseall, d, fetch_bse(d, raw_dir / "bse", check_calendar=False))


def _file_backfill(
    label: str,
    start: date,
    end: date,
    *,
    exchange: Exchange = "NSE",
    out_dir: Path,
    prices_dir: Path,
    skip_existing: bool,
    sleep_between: float,
    cached: Callable[[date], bool],
    load: Callable[[date], pl.DataFrame],
) -> None:
    """Shared day loop for per-day exchange files (delivery, F&O) written under `<out_dir>/<ex>/`.

    Days are the calendar's sessions (NSE and BSE share it) plus every date
    `<prices_dir>/<ex>/` has. A 404 counts as skipped, and no per-day failure
    stops the loop.
    """
    priced = {d for d in _dates_on_disk(prices_dir / exchange.lower()) if start <= d <= end}
    sessions = sorted(set(holidays.trading_days_between(start, end, "NSE")) | priced)
    console.print(
        f"[bold]{len(sessions)}[/bold] trading days in [cyan]{start}[/cyan] → [cyan]{end}[/cyan]"
    )

    counts = {"ok": 0, "skipped": 0, "failed": 0}
    attempted = 0
    with Progress(
        SpinnerColumn(),
        TextColumn("{task.description}"),
        BarColumn(),
        TextColumn("{task.completed}/{task.total}"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task(label, total=len(sessions))
        for d in sessions:
            if skip_existing and partition_path(out_dir, exchange, d).exists():
                counts["skipped"] += 1
                progress.update(task, advance=1, description=f"[dim]skip[/dim]    {exchange} {d}")
                continue
            # Only a download waits; a cached file needs no request.
            if not cached(d):
                if attempted:
                    time.sleep(sleep_between)
                attempted += 1
            progress.update(task, description=f"[cyan]{exchange}[/cyan] {label} {d}")
            try:
                write_partitioned(load(d), out_dir, exchange)
                counts["ok"] += 1
            except BhavcopyNotFoundError as e:
                counts["skipped"] += 1
                console.print(f"  [yellow]missing[/yellow] {exchange} {d}: {e}")
            except BhavcopyFetchError as e:
                counts["failed"] += 1
                console.print(f"  [red]fail[/red] {exchange} {d}: {e}")
            except Exception as e:  # noqa: BLE001  # keep loop alive on any per-day error
                counts["failed"] += 1
                console.print(f"  [red]error[/red] {exchange} {d}: {type(e).__name__}: {e}")
            progress.update(task, advance=1)

    summary = Table(title=f"{label} backfill summary", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Written", justify="right", style="green")
    summary.add_column("Skipped", justify="right", style="yellow")
    summary.add_column("Failed", justify="right", style="red")
    summary.add_row(exchange, str(counts["ok"]), str(counts["skipped"]), str(counts["failed"]))
    console.print(summary)


fo_app = typer.Typer(
    name="fo",
    help="NSE equity derivatives (futures and options) end-of-day bhavcopy.",
    no_args_is_help=True,
)
app.add_typer(fo_app)


@fo_app.command("backfill")
def fo_backfill(
    from_date: Annotated[str, typer.Option("--from", help="Start date YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to", help="End date YYYY-MM-DD (inclusive)")],
    raw_dir: Annotated[Path, typer.Option("--raw-dir")] = DEFAULT_RAW_DIR,
    out_dir: Annotated[Path, typer.Option("--out-dir")] = DEFAULT_FO_OUT_DIR,
    prices_dir: Annotated[
        Path,
        typer.Option(
            "--prices-dir",
            help="Root of partitioned bhavcopy parquet; every date `nse/` has is fetched too",
        ),
    ] = DEFAULT_OUT_DIR,
    skip_existing: Annotated[
        bool,
        typer.Option(
            "--skip-existing/--overwrite",
            help="Skip dates whose parquet already exists",
        ),
    ] = True,
    sleep_between: Annotated[
        float,
        typer.Option("--sleep", help="Seconds to wait between downloads (politeness to NSE archives)"),
    ] = 1.0,
) -> None:
    """Fetch the NSE F&O bhavcopy over a date range into `<out-dir>/nse/`.

    One row per contract per day, both source formats mapped onto one schema
    (`pipeline.fo.FO_SCHEMA`). Same day selection and failure handling as
    `delivery backfill`.
    """
    _banner()
    start = _parse_date(from_date)
    end = _parse_date(to_date)
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")
    fo_raw = raw_dir / "nse_fo"
    _file_backfill(
        "fo",
        start,
        end,
        out_dir=out_dir,
        prices_dir=prices_dir,
        skip_existing=skip_existing,
        sleep_between=sleep_between,
        cached=lambda d: (fo_raw / fo_csv_name(d)).exists(),
        load=lambda d: parse_fo(fetch_nse_fo(d, fo_raw), d),
    )


@fo_app.command("stats")
def fo_stats(
    year: Annotated[int, typer.Option("--year", help="Calendar year to compute")],
    fo_dir: Annotated[Path, typer.Option("--fo-dir", help="F&O tree root holding nse/year=YYYY/")] = DEFAULT_FO_OUT_DIR,
    out_dir: Annotated[Path, typer.Option("--out-dir")] = Path("data/stats/fo_stats"),
    greeks_dir: Annotated[Path, typer.Option("--greeks-dir")] = Path("data/stats/fo_greeks"),
) -> None:
    """Per-underlying, per-expiry daily stats (PCR, max pain, buildup, rollover, ATM IV, skew) for one year.

    Also writes IV and Greeks for every traded option to `<greeks-dir>/nse_<year>.parquet`. For
    the current year it writes the last sessions to `fo_recent/nse.parquet` beside `<out-dir>`.
    Every contract with Greeks also goes to `fo_months/nse/<YYYY-MM>/<SYMBOL>.parquet` beside `<out-dir>`,
    and the futures to `fo_futures/nse_<year>.parquet`.

    Reads the year's rollup and dailies, plus the previous year's last week
    when present so the first session gets a settle change. Writes
    `<out-dir>/nse_<year>.parquet`.
    """
    _banner()
    root = fo_dir / "nse"
    cur = sorted((root / f"year={year}").rglob("*.parquet"))
    if not cur:
        raise typer.BadParameter(f"no F&O parquet under {root / f'year={year}'}")
    frames = [pl.scan_parquet(cur)]
    prev = sorted((root / f"year={year - 1}").rglob("*.parquet"))
    if prev:
        frames.append(pl.scan_parquet(prev).filter(pl.col("date") >= date(year - 1, 12, 20)))
    cols = [*dict.fromkeys([*FO_KEY, *FO_STATS_COLS])]
    df = pl.concat([f.select(cols) for f in frames], how="diagonal_relaxed").unique(subset=FO_KEY, keep="last").collect()
    cur_df = df.filter(pl.col("date") >= date(year, 1, 1))
    greeks = pl.concat(
        [
            compute_fo_greeks(m)
            for m in cur_df.with_columns(pl.col("date").dt.month().alias("_m")).partition_by("_m", include_key=False)
        ]
        if not cur_df.is_empty()
        else [compute_fo_greeks(cur_df)]
    )
    del cur_df
    greeks_dir.mkdir(parents=True, exist_ok=True)
    gpath = greeks_dir / f"nse_{year}.parquet"
    greeks.sort(["symbol", "date", "expiry", "strike", "option_type"]).write_parquet(
        gpath, compression="zstd", row_group_size=20_000
    )
    console.print(f"fo greeks {year}: {greeks.height:,} rows, {greeks['iv'].null_count():,} without IV -> {gpath}")
    out = compute_fo_stats(df, since=date(year, 1, 1), iv=expiry_iv(greeks))
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"nse_{year}.parquet"
    out.write_parquet(path, compression="zstd", row_group_size=5_000)
    console.print(f"fo stats {year}: {out.height:,} rows, {out['date'].n_unique()} days -> {path}")
    if is_current(year, date.today()):
        recent = fo_recent(pl.scan_parquet(cur).unique(subset=FO_KEY, keep="last"), greeks)
        rpath = out_dir.parent / "fo_recent" / "nse.parquet"
        rpath.parent.mkdir(parents=True, exist_ok=True)
        recent.write_parquet(rpath, compression="zstd", row_group_size=10_000)
        console.print(f"fo recent: {recent.height:,} rows, {recent['date'].n_unique()} days -> {rpath}")
        del recent
    del df, out, greeks
    _fo_small_files(year, cur, gpath, out_dir.parent)


def _fo_small_files(year: int, files: list[Path], greeks: Path, out_dir: Path) -> None:
    rows = pl.scan_parquet(files).unique(subset=FO_KEY, keep="last")
    path = out_dir / "fo_futures" / f"nse_{year}.parquet"
    console.print(f"fo futures {year}: {write_fo_futures(rows, path):,} rows -> {path}")
    months = out_dir / "fo_months" / "nse"
    console.print(f"fo months {year}: {write_fo_months(rows, pl.scan_parquet(greeks), months):,} files -> {months}")


@fo_app.command("months")
def fo_months_cmd(
    year: Annotated[int, typer.Option("--year", help="Calendar year to write")],
    fo_dir: Annotated[Path, typer.Option("--fo-dir", help="F&O tree root holding nse/year=YYYY/")] = DEFAULT_FO_OUT_DIR,
    greeks_dir: Annotated[Path, typer.Option("--greeks-dir")] = Path("data/stats/fo_greeks"),
    out_dir: Annotated[Path, typer.Option("--out-dir")] = Path("data/months"),
) -> None:
    """Rebuild one year's `fo_months` and `fo_futures` files from the F&O and Greeks files already on disk."""
    _banner()
    files = sorted((fo_dir / "nse" / f"year={year}").rglob("*.parquet"))
    if not files:
        raise typer.BadParameter(f"no F&O parquet under {fo_dir / 'nse' / f'year={year}'}")
    _fo_small_files(year, files, greeks_dir / f"nse_{year}.parquet", out_dir)


@fo_app.command("pages")
def fo_pages_cmd(
    fo_dir: Annotated[Path, typer.Option("--fo-dir", help="F&O tree root holding nse/year=YYYY/")] = DEFAULT_FO_OUT_DIR,
    stats_dir: Annotated[Path, typer.Option("--stats-dir")] = Path("data/stats/fo_stats"),
    greeks_dir: Annotated[Path, typer.Option("--greeks-dir")] = Path("data/stats/fo_greeks"),
    out: Annotated[Path, typer.Option("--out")] = Path("data/fo_pages/api/v1/fo/pages.json"),
) -> None:
    """Latest day's F&O figures per underlying as one JSON file, for the website's symbol pages."""
    import json

    from pipeline.fo_pages import fo_pages

    _banner()
    files = sorted(stats_dir.glob("nse_*.parquet"))[-2:]
    if not files:
        raise typer.BadParameter(f"no F&O stats under {stats_dir}")
    stats = pl.concat([pl.read_parquet(f) for f in files], how="diagonal_relaxed")
    last = stats["date"].max()
    rows = pl.scan_parquet(sorted((fo_dir / "nse" / f"year={last.year}").rglob("*.parquet")))
    rows = rows.filter(pl.col("date") == last).unique(subset=FO_KEY, keep="last").collect()
    greeks = pl.scan_parquet(greeks_dir / f"nse_{last.year}.parquet").filter(pl.col("date") == last).collect()
    pages = fo_pages(stats, rows, greeks)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(pages, separators=(",", ":"), allow_nan=False))
    console.print(f"fo pages {last}: {len(pages['symbols'])} symbols, {out.stat().st_size / 1e6:.1f} MB -> {out}")


events_app = typer.Typer(
    name="events",
    help="NSE bulk/block deals, insider (PIT Reg 7), SAST Reg 29 and Reg 31 pledges. Private bucket only.",
    no_args_is_help=True,
)
app.add_typer(events_app)


class EventsDataset(str, Enum):
    DEALS = "deals"
    INSIDER = "insider"
    SAST = "sast"
    PLEDGES = "pledges"
    ALL = "all"


DEFAULT_EVENTS_DIR = Path("data/events")
EVENTS_START = {"deals": date(2010, 1, 1), "insider": date(2015, 12, 1), "sast": date(2015, 12, 1), "pledges": date(2014, 1, 1)}


def _events_run(
    datasets: list[str],
    spans: dict[str, tuple[date, date]],
    data_dir: Path,
    symbol_history: Path | None,
    sleep_between: float,
    from_r2: bool,
    bucket: str | None,
    latest_deals: bool,
) -> None:
    from pipeline.events import build, sources, store
    from pipeline.events.client import NseBlockedError, NseClient, NseFetchError

    if from_r2 and not bucket:
        raise typer.BadParameter("--from-r2 needs --bucket (the private FO_BUCKET)")
    client = NseClient(min_interval=sleep_between, log_path=data_dir / "raw" / "requests.log")
    today = datetime.now(IST).date()
    sh = symbol_history or data_dir / "symbol_history" / "nse.parquet"
    if not sh.exists():
        console.print(f"[yellow]no symbol history at {sh}[/yellow]: ISIN only from XBRL and current listings")
    failed = False
    try:
        lists = sources.refresh_equity_lists(client, data_dir / "raw")
    except NseBlockedError as e:
        console.print(f"[red]NSE blocked[/red]: {e}")
        raise typer.Exit(code=2) from e
    except NseFetchError as e:
        console.print(f"[yellow]equity lists unavailable[/yellow]: {e}")
        lists = []
    hist, current = store.load_isin_ref(sh, lists)

    table = Table(title="events", border_style="cyan")
    for c in ("Dataset", "Span", "Rows", "ISIN", "Years (before -> after)", "Requests"):
        table.add_column(c)
    for ds in datasets:
        start, end = spans[ds]
        for y in range(start.year, end.year + 1):
            s, e = max(start, date(y, 1, 1)), min(end, date(y, 12, 31))
            console.print(f"[cyan]{ds}[/cyan] {s} -> {e}")
            before = client.requests
            try:
                res = build.run(
                    ds, client, data_dir, s, e,
                    today=today, hist=hist, current=current,
                    latest_deals=latest_deals and e >= today - timedelta(days=7),
                    from_r2_bucket=bucket if from_r2 else None,
                    progress=lambda m: console.print(f"  [dim]{m}[/dim]"),
                )
            except NseBlockedError as err:
                console.print(table)
                console.print(f"[red]NSE blocked[/red]: {err}")
                raise typer.Exit(code=2) from err
            except NseFetchError as err:
                failed = True
                console.print(f"  [red]fail[/red] {ds} {s} -> {e}: {err}")
                continue
            pct = f"{res.isin_matched / res.rows:.1%}" if res.rows else "-"
            yrs = ", ".join(f"{k}: {a:,} -> {b:,}" for k, (a, b) in res.years.items()) or "-"
            table.add_row(ds, f"{s} -> {e}", f"{res.rows:,}", pct, yrs, str(client.requests - before))
            st = res.stats
            if st.xbrl_missing or st.xbrl_bad or st.ixbrl_used:
                console.print(
                    f"  xbrl: {st.filings} filings, {st.ixbrl_used} via iXBRL, "
                    f"{len(st.xbrl_missing)} with no file, {len(st.xbrl_bad)} unparsable"
                )
    console.print(table)
    if failed:
        raise typer.Exit(code=1)


def _events_datasets(dataset: EventsDataset) -> list[str]:
    return ["deals", "insider", "sast", "pledges"] if dataset == EventsDataset.ALL else [dataset.value]


@events_app.command("fetch")
def events_fetch(
    dataset: Annotated[EventsDataset, typer.Option("--dataset", case_sensitive=False)] = EventsDataset.ALL,
    from_date: Annotated[
        Optional[str], typer.Option("--from", help="Start YYYY-MM-DD (default: each dataset's first year)")
    ] = None,
    to_date: Annotated[Optional[str], typer.Option("--to", help="End YYYY-MM-DD inclusive (default: today IST)")] = None,
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Root: raw/ cache, out/events/ parquet")] = DEFAULT_EVENTS_DIR,
    symbol_history: Annotated[
        Optional[Path], typer.Option("--symbol-history", help="NSE symbol_history parquet (default <data-dir>/symbol_history/nse.parquet)")
    ] = None,
    sleep_between: Annotated[float, typer.Option("--sleep", help="Minimum seconds between NSE requests")] = 1.2,
    from_r2: Annotated[bool, typer.Option("--from-r2", help="Start each touched year from the bucket's copy")] = False,
    bucket: Annotated[Optional[str], typer.Option("--bucket", help="Private bucket for --from-r2")] = None,
) -> None:
    """Fetch a date range from NSE (cached raw), normalize and upsert into `<data-dir>/out/events/`.

    Publish with `tej-bazaar publish-r2 --data-dir <data-dir>/out --bucket $FO_BUCKET`.
    Stops with exit code 2 on an NSE 403.
    """
    _banner()
    today = datetime.now(IST).date()
    end = _parse_date(to_date) if to_date else today
    datasets = _events_datasets(dataset)
    spans = {}
    for ds in datasets:
        start = _parse_date(from_date) if from_date else EVENTS_START[ds]
        if end < start:
            raise typer.BadParameter("--to must be on or after --from")
        spans[ds] = (start, end)
    _events_run(datasets, spans, data_dir, symbol_history, sleep_between, from_r2, bucket, latest_deals=end >= today)


@events_app.command("refresh")
def events_refresh(
    dataset: Annotated[EventsDataset, typer.Option("--dataset", case_sensitive=False)] = EventsDataset.ALL,
    days: Annotated[int, typer.Option("--days", help="Trailing calendar days to re-pull")] = 7,
    data_dir: Annotated[Path, typer.Option("--data-dir")] = DEFAULT_EVENTS_DIR,
    symbol_history: Annotated[Optional[Path], typer.Option("--symbol-history")] = None,
    sleep_between: Annotated[float, typer.Option("--sleep")] = 1.2,
    from_r2: Annotated[bool, typer.Option("--from-r2")] = False,
    bucket: Annotated[Optional[str], typer.Option("--bucket")] = None,
) -> None:
    """Daily cron: deals for the latest day (plus the trailing window), others over the trailing window."""
    _banner()
    today = datetime.now(IST).date()
    start = today - timedelta(days=days)
    datasets = _events_datasets(dataset)
    _events_run(datasets, {ds: (start, today) for ds in datasets}, data_dir, symbol_history, sleep_between, from_r2, bucket, latest_deals=True)


@app.command("unusual")
def unusual(
    year: Annotated[int, typer.Option("--year", help="Calendar year to compute")],
    exchange: Annotated[str, typer.Option("--exchange")] = "nse",
    adjusted_dir: Annotated[Path, typer.Option("--adjusted-dir", help="Holds <ex>_<YYYY>.parquet")] = Path("data/derived/prices_adjusted"),
    delivery_dir: Annotated[Path, typer.Option("--delivery-dir", help="Delivery tree root holding <ex>/year=YYYY/")] = Path("data/out/delivery"),
    fo_stats_dir: Annotated[Path, typer.Option("--fo-stats-dir", help="Holds nse_<YYYY>.parquet")] = Path("data/stats/fo_stats"),
    out_dir: Annotated[Path, typer.Option("--out-dir")] = Path("data/stats/unusual"),
) -> None:
    """Days a stock did something far outside its own recent normal, for one year.

    Reads the year and the one before from each tree so the trailing windows
    are full on 1 January. Delivery and F&O stats are optional. Writes
    `<out-dir>/<ex>_<year>.parquet`.
    """
    _banner()
    ex = exchange.lower()
    years = [year - 1, year]
    adj = [adjusted_dir / f"{ex}_{y}.parquet" for y in years]
    adj = [p for p in adj if p.exists()]
    if not adj or adj[-1].name != f"{ex}_{year}.parquet":
        raise typer.BadParameter(f"no {ex}_{year}.parquet under {adjusted_dir}")
    prices = pl.concat([pl.read_parquet(p) for p in adj], how="diagonal_relaxed")
    dl = [f for y in years for f in sorted((delivery_dir / ex / f"year={y}").rglob("*.parquet"))]
    delivery = pl.concat([pl.read_parquet(f) for f in dl], how="diagonal_relaxed").unique(["date", "symbol", "series"], keep="last") if dl else None
    fs = [fo_stats_dir / f"nse_{y}.parquet" for y in years] if ex == "nse" else []
    fs = [p for p in fs if p.exists()]
    fo = pl.read_parquet(fs) if fs else None
    out = compute_unusual(prices, delivery, fo, since=date(year, 1, 1))
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{ex}_{year}.parquet"
    out.write_parquet(path, compression="zstd", row_group_size=5_000)
    console.print(f"unusual {ex} {year}: {out.height:,} rows over {out['date'].n_unique()} days -> {path}")


actions_app = typer.Typer(
    name="actions",
    help="Corporate-action ingestion (dividends, splits, bonus, rights, ...).",
    no_args_is_help=True,
)
app.add_typer(actions_app)


@actions_app.command("fetch")
def actions_fetch(
    from_date: Annotated[
        str | None,
        typer.Option("--from", help="Start date YYYY-MM-DD (or use --year)"),
    ] = None,
    to_date: Annotated[
        str | None,
        typer.Option("--to", help="End date YYYY-MM-DD inclusive (or use --year)"),
    ] = None,
    year: Annotated[
        int | None,
        typer.Option(
            "--year",
            help="Fetch full calendar year (Jan 1 to Dec 31). "
            "Writes annual parquet `<exchange>_<year>.parquet` for stable cron output.",
        ),
    ] = None,
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to fetch", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    cache_dir: Annotated[
        Path, typer.Option("--cache-dir", help="Directory for raw JSON cache")
    ] = DEFAULT_ACTIONS_CACHE_DIR,
    out_dir: Annotated[
        Path, typer.Option("--out-dir", help="Directory for normalized parquet output")
    ] = DEFAULT_ACTIONS_OUT_DIR,
    refresh_scrip_map: Annotated[
        bool,
        typer.Option(
            "--refresh-scrip-map",
            help="Re-pull BSE scrip-to-ISIN master (otherwise uses cached copy)",
        ),
    ] = False,
) -> None:
    """Fetch corporate actions for a date range and write normalized parquet."""
    _banner()
    if year is not None:
        if from_date or to_date:
            raise typer.BadParameter("--year is mutually exclusive with --from/--to")
        start = date(year, 1, 1)
        end = date(year, 12, 31)
        stem_for = lambda ex: f"{ex.lower()}_{year}"  # noqa: E731
    else:
        if not from_date or not to_date:
            raise typer.BadParameter("provide --from and --to (or --year)")
        start = _parse_date(from_date)
        end = _parse_date(to_date)
        stem_for = lambda ex: f"{ex.lower()}_{start:%Y%m%d}_{end:%Y%m%d}"  # noqa: E731
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")

    exchanges = _exchanges(exchange)
    out_dir.mkdir(parents=True, exist_ok=True)

    bse_scrip_map: dict[str, str] | None = None
    if "BSE" in exchanges:
        try:
            bse_scrip_map = load_bse_scrip_to_isin(cache_dir, refresh=refresh_scrip_map)
        except ActionsFetchError as e:
            console.print(f"[yellow]warn[/yellow] BSE scrip map unavailable, ISIN will be null: {e}")
            bse_scrip_map = None

    summary = Table(title="actions fetch", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Raw rows", justify="right")
    summary.add_column("Parsed", justify="right", style="green")
    summary.add_column("ISIN match", justify="right")
    summary.add_column("Output", style="dim")

    failed: list[str] = []
    for ex in exchanges:
        try:
            if ex == "NSE":
                raw = fetch_nse_actions(start, end, cache_dir)
            else:
                raw = fetch_bse_actions(start, end, cache_dir)
        except ActionsFetchError as e:
            console.print(f"[red]error[/red] {ex}: {e}")
            print(f"::warning::{ex} corp-actions fetch failed, keeping previous {ex} actions")
            failed.append(ex)
            continue

        actions = parse_actions(raw, ex, scrip_to_isin=bse_scrip_map if ex == "BSE" else None)
        df = actions_to_polars(actions)
        with_isin = sum(1 for a in actions if a.isin)
        out_path = out_dir / f"{stem_for(ex)}.parquet"
        df.write_parquet(out_path)
        summary.add_row(ex, str(len(raw)), str(df.height),
                        f"{with_isin}/{df.height}", str(out_path))

    console.print(summary)
    if len(failed) == len(exchanges):
        raise typer.Exit(code=1)


@actions_app.command("reparse")
def actions_reparse(
    actions_dir: Annotated[
        Path, typer.Option("--actions-dir", help="Directory of <ex>_<YYYY>.parquet action files")
    ] = DEFAULT_ACTIONS_OUT_DIR,
) -> None:
    """Recompute ratio, cash and face values from `raw_subject` in place.

    The classified fields are derived from the announcement text at fetch
    time. When the extractor improves (multi-part dividends, par value
    notes) the stored files are stale until re-fetched; this rewrites them
    from the text they already carry, adding the dividend row of a bonus,
    split or rights line that also declares one, then applies the sourced
    corrections in `pipeline/actions/curated.csv`. Idempotent, runs in the
    cron before the adjust step.
    """
    from collections import Counter

    from pipeline.actions.curated import (
        curated_dates,
        curated_split_rows,
        curated_types,
        is_curated,
        refiled,
    )
    from pipeline.actions.derive import is_derived
    from pipeline.actions.parse import _classify, _dividend_alongside, _extract_details

    _banner()
    files = sorted(p for p in actions_dir.glob("*_*.parquet") if _year_from_actions_filename(p) is not None)
    if not files:
        console.print(f"[yellow]no action files under {actions_dir}[/yellow]")
        return
    table = Table(title="actions reparse", border_style="cyan")
    table.add_column("File", style="dim")
    table.add_column("Rows", justify="right")
    table.add_column("Changed", justify="right", style="green")
    cols = ["type", "ratio_num", "ratio_den", "cash_amount", "face_value_from", "face_value_to"]
    listed = set(curated_dates())
    for path in files:
        df = pl.read_parquet(path)
        ex = path.name.split("_")[0].upper()
        added = curated_split_rows(_year_from_actions_filename(path)) if ex == "NSE" else []
        kept_isin = {(r["symbol"], r["ex_date"]): r["isin"] for r in df.iter_rows(named=True) if is_curated(r["raw_subject"])}
        # A bonus, split or rights line that also declares a dividend gives two rows, and a file holds
        # both, or only the first if it was written before that. Rows that share every column but the
        # parsed ones are one announcement, standing for as many records as it has rows of any one
        # type (the feed repeats some records exactly). Each record's rows are written once, where its
        # first row was, so a second run adds nothing.
        record_cols = [c for c in df.columns if c not in cols]
        seen: dict[tuple, Counter[str]] = {}
        written: Counter[tuple] = Counter()
        rows: list[dict] = []
        for row in df.iter_rows(named=True):
            t, subj = row["type"], row["raw_subject"]
            if is_curated(subj) or (is_derived(subj) and ex == "NSE" and (row["symbol"], row["ex_date"]) in listed):
                continue
            # Rows derived from a price step carry a note, not an announcement; reparsing their
            # text would classify them as "other" and throw away the ratio.
            if is_derived(subj):
                rows.append(row)
                continue
            if subj:
                key = tuple(row[c] for c in record_cols)
                counts = seen.setdefault(key, Counter())
                counts[t] += 1
                if counts[t] <= written[key]:
                    continue
                written[key] += 1
            # The type is derived from the text like every other field, so reclassify it too. A
            # face value split written "Fv Splt Frm Rs 10 To Re 1" was stored as "other" and its
            # factor silently stayed 1.0 however well the details parsed.
            kind = _classify(subj) if subj else t
            for k in curated_types(ex, row["symbol"], row["ex_date"], kind):
                moved = refiled(ex, row["symbol"], row["ex_date"], k)
                rows.append({**row, **moved, **dict(zip(cols, (k, *_extract_details(k, subj or ""))))})
            cash = _dividend_alongside(kind, subj or "")
            if cash is not None:
                rows.append({**row, **dict(zip(cols, ("dividend", None, None, cash, None, None)))})
        rows += [{**r, "isin": kept_isin.get((r["symbol"], r["ex_date"]))} for r in added]
        new = pl.DataFrame(rows, schema=df.schema)
        # Rows rewritten, added or dropped. Compared as whole rows, so a None filled with a value
        # counts: != gave null for it, and a file whose only changes were of that kind was never
        # rewritten.
        old_rows, new_rows = Counter(df.rows()), Counter(new.rows())
        changed = max(sum((new_rows - old_rows).values()), sum((old_rows - new_rows).values()))
        if changed:
            new.write_parquet(path)
        table.add_row(path.name, str(df.height), str(changed))
    console.print(table)


@actions_app.command("derive")
def actions_derive(
    adjusted_dir: Annotated[
        Path, typer.Option("--adjusted-dir", help="Directory of adjusted price parquet")
    ] = DEFAULT_PRICES_ADJUSTED_DIR,
    actions_dir: Annotated[
        Path, typer.Option("--actions-dir", help="Directory of action parquet")
    ] = DEFAULT_ACTIONS_OUT_DIR,
    exchange: Annotated[
        ExchangeChoice, typer.Option("--exchange", "-e", case_sensitive=False)
    ] = ExchangeChoice.NSE,
    threshold: Annotated[float, typer.Option("--threshold")] = 0.40,
    write: Annotated[
        bool, typer.Option("--write", help="Write the derived actions; otherwise only print them")
    ] = False,
    clear: Annotated[
        bool, typer.Option("--clear", help="Remove every previously derived row and stop")
    ] = False,
) -> None:
    """Add split actions for cliffs the exchange never announced, chiefly ETF unit splits.

    Prints what it would do and changes nothing unless `--write` is passed. A step is only
    derived when no action of any kind sits within five days of it and the implied ratio is one
    issuers actually use, so a demerger or rights issue the pipeline deliberately leaves unscaled
    is never overridden. Derived rows say so in `raw_subject`. Run `actions adjust` afterwards.
    """
    from pipeline.actions.audit import find_jumps
    from pipeline.actions.derive import (
        DERIVED_NOTE,
        derive_splits,
        drop_unbacked,
        merge_derived,
        relabel_derived,
    )

    _banner()
    if clear:
        removed = 0
        for ex in _exchanges(exchange):
            for path in sorted(actions_dir.glob(f"{ex.lower()}_*.parquet")):
                df = pl.read_parquet(path)
                keep = df.filter(~pl.col("raw_subject").str.starts_with(DERIVED_NOTE))
                if keep.height != df.height:
                    removed += df.height - keep.height
                    keep.write_parquet(path)
        console.print(f"removed {removed} derived rows; now run: actions adjust --all-years")
        return
    wrote = False
    for ex in _exchanges(exchange):
        if write:
            for path in sorted(actions_dir.glob(f"{ex.lower()}_*.parquet")):
                df = pl.read_parquet(path)
                fixed = relabel_derived(df, ex)
                if not fixed.equals(df):
                    fixed.write_parquet(path)
                    console.print(f"  {path.name}: derived rows relabelled {ex}")
        adjusted, actions = _load_adjusted_and_actions(ex, adjusted_dir, actions_dir)
        if adjusted is None:
            console.print(f"[yellow]no {ex} adjusted prices under {adjusted_dir}[/yellow]")
            continue
        if write and "close" in adjusted.columns:
            for path in sorted(actions_dir.glob(f"{ex.lower()}_*.parquet")):
                df = pl.read_parquet(path)
                keep = drop_unbacked(df, adjusted)
                if keep.height != df.height:
                    keep.write_parquet(path)
                    console.print(f"  {path.name}: dropped {df.height - keep.height} derived rows the raw close does not show")
            _, actions = _load_adjusted_and_actions(ex, adjusted_dir, actions_dir)
        jumps = find_jumps(adjusted, actions, threshold)
        derived = derive_splits(jumps, actions, exchange=ex)
        unexplained = sum(1 for j in jumps if not j.actions)
        console.print(
            f"{ex}: {unexplained} unexplained steps, [green]{len(derived)} derived[/green] across "
            f"{len({a.symbol for a in derived})} symbols; {unexplained - len(derived)} left for review"
        )
        table = Table(title=f"{ex.lower()} derived splits", border_style="green")
        for col in ("Symbol", "Ex date", "Ratio"):
            table.add_column(col)
        for a in sorted(derived, key=lambda a: a.ex_date, reverse=True)[:40]:
            ratio = (
                f"{a.face_value_from / a.face_value_to:.0f}:1"
                if a.face_value_to and a.face_value_from >= a.face_value_to
                else f"1:{a.face_value_to / a.face_value_from:.0f}"
            )
            table.add_row(a.symbol, str(a.ex_date), ratio)
        console.print(table)
        if not derived or not write:
            if derived:
                console.print("[dim]pass --write to apply, then run actions adjust[/dim]")
            continue
        by_year: dict[int, list] = {}
        for a in derived:
            by_year.setdefault(a.ex_date.year, []).append(a)
        for year, group in sorted(by_year.items()):
            path = actions_dir / f"{ex.lower()}_{year}.parquet"
            existing = pl.read_parquet(path) if path.exists() else pl.DataFrame([], schema=ACTION_SCHEMA)
            merged = merge_derived(existing, group)
            merged.write_parquet(path)
            console.print(f"  {path.name}: {existing.height} -> {merged.height} rows")
        wrote = True
    if wrote:
        console.print("[green]written[/green]; now run: actions adjust --all-years")


@actions_app.command("fill-isin")
def actions_fill_isin(
    exchange: Annotated[
        ExchangeChoice, typer.Option("--exchange", "-e", case_sensitive=False)
    ] = ExchangeChoice.BOTH,
    prices_dir: Annotated[
        Path, typer.Option("--prices-dir", help="Root of partitioned bhavcopy parquet")
    ] = DEFAULT_OUT_DIR,
    actions_dir: Annotated[
        Path, typer.Option("--actions-dir", help="Directory of action parquet")
    ] = DEFAULT_ACTIONS_OUT_DIR,
) -> None:
    """Fill action rows with no ISIN from the ISIN their symbol traded under before the ex date.

    Derived ETF splits carry no ISIN. This is the match `actions adjust` already makes in memory,
    written into the published actions so consumers see it too. A row whose symbol has no earlier
    price history stays null. Run before the final `actions adjust`.
    """
    _banner()
    from pipeline.isin_backfill import apply_isin_anchors

    for ex in _exchanges(exchange):
        paths = sorted((prices_dir / ex.lower()).rglob("*.parquet"))
        action_paths = sorted(actions_dir.glob(f"{ex.lower()}_*.parquet"))
        if not paths or not action_paths:
            console.print(f"[yellow]skip[/yellow] {ex}: no prices or actions")
            continue
        prices = pl.concat(
            [pl.read_parquet(p, columns=["symbol", "isin", "date"], hive_partitioning=False) for p in paths],
            how="vertical_relaxed",
        )
        prices = apply_isin_anchors(prices, _isin_anchors_for(prices_dir / ex.lower(), _action_isins(actions_dir, ex)))
        filled = 0
        for path in action_paths:
            df = pl.read_parquet(path)
            out = fill_missing_action_isins(df, prices)
            n = out["isin"].is_not_null().sum() - df["isin"].is_not_null().sum()
            if n:
                out.write_parquet(path)
                filled += n
        console.print(f"{ex}: filled {filled} action ISINs")


@actions_app.command("as-traded")
def actions_as_traded(
    out_dir: Annotated[Path, typer.Option("--out-dir", help="Where the corrected copies go")],
    history_dir: Annotated[
        Path, typer.Option("--history-dir", help="Directory of symbol-history parquet")
    ] = Path("data/derived/symbol_history"),
    actions_dir: Annotated[
        Path, typer.Option("--actions-dir", help="Directory of action parquet")
    ] = DEFAULT_ACTIONS_OUT_DIR,
) -> None:
    """Write copies of the action files with the symbol and ISIN that traded before each ex date.

    For publishing only. The source files stay as filed: the next run reads them back.
    """
    _banner()
    from pipeline.actions.published import as_traded

    if out_dir.resolve() == actions_dir.resolve():
        raise typer.BadParameter("--out-dir must differ from --actions-dir")
    paths = sorted(p for p in actions_dir.glob("*_*.parquet") if _year_from_actions_filename(p) is not None)
    histories = {ex: history_dir / f"{ex}.parquet" for ex in {p.stem.split("_")[0] for p in paths}}
    missing = [str(p) for p in histories.values() if not p.exists()]
    if not paths or missing:
        raise typer.BadParameter(f"no {', '.join(missing) or f'action files under {actions_dir}'}")
    history = pl.concat([pl.read_parquet(p) for p in histories.values()], how="vertical_relaxed")
    out_dir.mkdir(parents=True, exist_ok=True)
    for path in paths:
        df = pl.read_parquet(path)
        out = as_traded(df, history)
        out.write_parquet(out_dir / path.name, compression="zstd")
        console.print(f"{path.name}: {out.height} rows, {df.height - out.height} repeats dropped")


@actions_app.command("audit")
def actions_audit(
    adjusted_dir: Annotated[
        Path, typer.Option("--adjusted-dir", help="Directory of adjusted price parquet")
    ] = DEFAULT_PRICES_ADJUSTED_DIR,
    actions_dir: Annotated[
        Path, typer.Option("--actions-dir", help="Directory of action parquet")
    ] = DEFAULT_ACTIONS_OUT_DIR,
    exchange: Annotated[
        ExchangeChoice, typer.Option("--exchange", "-e", case_sensitive=False)
    ] = ExchangeChoice.NSE,
    threshold: Annotated[
        float, typer.Option("--threshold", help="One day move that counts as a jump")
    ] = 0.40,
    split_threshold: Annotated[
        float,
        typer.Option(
            "--split-threshold",
            min=0.0,
            help="One day move that counts as a jump on a split or bonus ex date, if lower",
        ),
    ] = 0.20,
    limit: Annotated[int, typer.Option("--limit", help="Rows to print for each cause")] = 40,
) -> None:
    """Report adjusted series that still jump, and what each jump lands on.

    Each jump gets a cause from the actions on its date. Factor 1.0 means a split, bonus or dividend
    on the date gets a factor of 1.0. Residual means there are actions of those types, all their
    computed factors differ from 1.0, and the step remains. No action means nothing matched, as is
    usual for ETF unit splits. Not adjusted covers demergers, schemes of arrangement, rights issues
    and similar events left unadjusted by design. Split and bonus dates use the lower of
    `--threshold` and `--split-threshold`, since a missed 1:2 bonus is a 33% step. Exits 1 when any
    jump has one of the first three causes.
    """
    from pipeline.actions.audit import CAUSES, NOT_ADJUSTED, find_jumps

    _banner()
    found = 0
    for ex in _exchanges(exchange):
        adjusted, actions = _load_adjusted_and_actions(ex, adjusted_dir, actions_dir)
        if adjusted is None:
            console.print(f"[yellow]no {ex} adjusted prices under {adjusted_dir}[/yellow]")
            continue
        jumps = find_jumps(adjusted, actions, threshold, split_threshold=split_threshold)
        found += sum(not j.explained for j in jumps)
        by_cause = {c: [j for j in jumps if j.cause == c] for c in CAUSES}
        console.print(
            f"{ex}: {adjusted.height:,} adjusted bars, {len(jumps)} jumps beyond {threshold:.0%} "
            f"({min(threshold, split_threshold):.0%} on a split or bonus ex date): "
            + ", ".join(f"{len(js)} {c}" for c, js in by_cause.items())
        )
        for cause, js in by_cause.items():
            if not js:
                continue
            table = Table(
                title=f"{ex} jumps, {cause}: {len(js)} across {len({j.symbol for j in js})} symbols",
                border_style="dim" if cause == NOT_ADJUSTED else "red",
            )
            for col in ("Symbol", "Previous", "Close", "Date", "Close", "Implied", "Actions"):
                table.add_column(col, justify="right" if "Close" in col else "left")
            for j in sorted(js, key=lambda j: j.date, reverse=True)[:limit]:
                acts = "; ".join(f"{a.type} x{a.factor:.3f}: {a.raw_subject}" for a in j.actions)
                table.add_row(
                    j.symbol,
                    str(j.prev_date),
                    f"{j.prev_close:,.2f}",
                    str(j.date),
                    f"{j.close:,.2f}",
                    j.implied,
                    Text(acts),
                )
            console.print(table)
    if found:
        raise typer.Exit(1)


@actions_app.command("adjust")
def actions_adjust(
    year: Annotated[
        Optional[int],
        typer.Option("--year", help="Calendar year to adjust (omit with --all-years)"),
    ] = None,
    all_years: Annotated[
        bool,
        typer.Option("--all-years", help="Re-adjust every year of bhavcopy on disk"),
    ] = False,
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to adjust", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    prices_dir: Annotated[
        Path,
        typer.Option("--prices-dir", help="Root of partitioned bhavcopy parquet"),
    ] = DEFAULT_OUT_DIR,
    actions_dir: Annotated[
        Path,
        typer.Option("--actions-dir", help="Directory containing actions parquet"),
    ] = DEFAULT_ACTIONS_OUT_DIR,
    out_dir: Annotated[
        Path,
        typer.Option("--out-dir", help="Directory for adjusted prices parquet"),
    ] = DEFAULT_PRICES_ADJUSTED_DIR,
    history_dir: Annotated[
        Optional[Path],
        typer.Option("--history-dir", help="Also write every year as one <ex>.parquet here (with --all-years)"),
    ] = None,
    demerger_dir: Annotated[
        Path | None,
        typer.Option("--demerger-dir", help="Write every demerger decision (V, factor, status) as <ex>.parquet here"),
    ] = None,
) -> None:
    """Compute back-adjusted prices using corporate actions.

    Reads bhavcopy parquet under `<prices-dir>/<ex>/year=<year>/**` and the
    actions parquet at `<actions-dir>/<ex>_<year>.parquet`. Writes adjusted
    prices to `<out-dir>/<ex>_<year>.parquet`.

    Use `--all-years` to re-adjust every year on disk. Required when a new
    corporate action lands that affects older years' adjusted closes (a 2026
    bonus retroactively changes the 2024 adj_close for that ISIN).
    """
    _banner()
    if all_years and year is not None:
        raise typer.BadParameter("--year and --all-years are mutually exclusive")
    if not all_years and year is None:
        raise typer.BadParameter("provide --year YYYY or --all-years")
    if history_dir is not None and not all_years:
        raise typer.BadParameter("--history-dir needs --all-years")

    exchanges = _exchanges(exchange)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = Table(title="actions adjust", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Year", justify="right")
    summary.add_column("Price rows", justify="right")
    summary.add_column("Actions", justify="right")
    summary.add_column("Adjusted rows", justify="right", style="green")
    summary.add_column("Output", style="dim")

    for ex in exchanges:
        if all_years:
            years = _price_years_on_disk(prices_dir / ex.lower())
            if not years:
                console.print(f"[yellow]skip[/yellow] {ex}: no bhavcopy parquet under "
                              f"{prices_dir / ex.lower()}")
                continue
        else:
            years = [year]

        anchors = _isin_anchors_for(prices_dir / ex.lower(), _action_isins(actions_dir, ex))
        if not anchors.is_empty():
            console.print(f"[dim]{ex}: backfilling ISIN for {anchors.height} symbols "
                          f"continuous across the legacy cutover[/dim]")
        chain = _chain_for(prices_dir / ex.lower(), anchors)
        linked = chain.filter(pl.col("isin") != pl.col("chain_isin")).height
        if linked:
            console.print(f"[dim]{ex}: {linked} ISINs linked into instrument chains "
                          f"(face value changes, re-listings)[/dim]")
        audit = None
        for y in sorted(years):
            a = _adjust_one_year(ex, y, prices_dir, actions_dir, out_dir, summary, anchors, chain)
            if audit is None:
                audit = a
        if demerger_dir is not None and audit is not None:
            demerger_dir.mkdir(parents=True, exist_ok=True)
            out = demerger_dir / f"{ex.lower()}.parquet"
            audit.write_parquet(out)
            n_adj = audit.filter(pl.col("status") == "adjusted").height
            summary.add_row(ex, "demergers", "-", str(audit.height), str(n_adj), str(out))
        if history_dir is not None:
            _write_history(ex, years, out_dir, history_dir, summary)

    console.print(summary)


def _write_history(ex: str, years: list[int], adjusted_dir: Path, history_dir: Path, summary: Table) -> None:
    """Every adjusted year in one symbol-sorted file, so the API reads one stock's
    whole history from one object instead of one per year."""
    paths = [adjusted_dir / f"{ex.lower()}_{y}.parquet" for y in years]
    missing = [p.name for p in paths if not p.exists()]
    if missing:
        raise RuntimeError(f"{ex} history not written, missing {', '.join(missing)}")
    df = pl.concat([pl.read_parquet(p) for p in paths], how="diagonal_relaxed").sort(["symbol", "date"])
    history_dir.mkdir(parents=True, exist_ok=True)
    out = history_dir / f"{ex.lower()}.parquet"
    df.write_parquet(out, compression="zstd", row_group_size=50_000)
    summary.add_row(ex, "history", str(df.height), "-", str(df.height), str(out))


def _chain_for(prices_root: Path, anchors: pl.DataFrame | None = None) -> pl.DataFrame:
    """Instrument chains over every price year under ``prices_root``."""
    from pipeline.instrument import chain_map
    from pipeline.isin_backfill import apply_isin_anchors

    files = sorted(prices_root.rglob("*.parquet"))
    if not files:
        return chain_map(pl.DataFrame({"date": [], "symbol": [], "isin": []}))
    prices = pl.concat(
        [pl.read_parquet(p, columns=["symbol", "isin", "date"]) for p in files],
        how="vertical_relaxed",
    )
    if anchors is not None and not anchors.is_empty():
        prices = apply_isin_anchors(prices, anchors)
    return chain_map(prices)


def _adjust_one_year(
    ex: str,
    year: int,
    prices_dir: Path,
    actions_dir: Path,
    out_dir: Path,
    summary: Table,
    anchors: pl.DataFrame | None = None,
    chain: pl.DataFrame | None = None,
) -> pl.DataFrame | None:
    """Adjust one year; returns the demerger decisions for actions on or after it."""
    prices_glob = list((prices_dir / ex.lower()).rglob(f"year={year}/**/*.parquet"))
    if not prices_glob:
        console.print(f"[yellow]skip[/yellow] {ex} {year}: no bhavcopy parquet under "
                      f"{prices_dir / ex.lower()}/year={year}")
        return None

    prices = _read_bhavcopy_mixed(prices_glob)
    if anchors is not None and not anchors.is_empty():
        from pipeline.isin_backfill import apply_isin_anchors

        prices = apply_isin_anchors(prices, anchors)

    # Back-adjusting prices in `year` must apply EVERY corporate action
    # whose ex_date > any price date in this slice, i.e. all future
    # actions across later annual files. Otherwise a 2024 price won't
    # see a 2025 1:1 bonus and ends up ~2x the true adjusted close.
    future_action_paths = sorted(
        actions_dir.glob(f"{ex.lower()}_*.parquet")
    )
    future_action_paths = [
        p for p in future_action_paths
        if _year_from_actions_filename(p) is not None
        and _year_from_actions_filename(p) >= year
    ]
    if not future_action_paths:
        console.print(f"[yellow]skip[/yellow] {ex} {year}: no actions parquet for years >= {year}")
        return None
    from pipeline.actions.curated import with_price_basis

    actions = with_price_basis(pl.concat([pl.read_parquet(p) for p in future_action_paths]))

    # NSE sometimes tags actions to a stale ISIN (e.g. HDFC merger
    # legacy). Re-resolve each action's ISIN against what its symbol
    # actually traded under on ex_date in our price history. The
    # symbol-history lookup needs to span every action's ex_date, so
    # build it from ALL years of prices, not just the year being
    # adjusted.
    all_prices_paths = sorted(
        (prices_dir / ex.lower()).rglob("*.parquet")
    )
    lookup = prices
    if all_prices_paths:
        all_prices = pl.concat(
            [pl.read_parquet(p, columns=[c for c in ("symbol", "isin", "date", "open", "close")
                                         if c in pl.read_parquet_schema(p)])
             for p in all_prices_paths],
            how="diagonal_relaxed",
        )
        if anchors is not None and not anchors.is_empty():
            from pipeline.isin_backfill import apply_isin_anchors

            all_prices = apply_isin_anchors(all_prices, anchors)
        actions = resolve_isin_via_symbol_history(actions, all_prices)
        # Dividend factors need the close on the session before each
        # ex_date. Actions in later years must look that up in those
        # years' prices, not in this year's slice, or every future
        # dividend is priced off the 31 December close and the cumulative
        # factor steps at each 1 January.
        lookup = all_prices

    # Partition by instrument chain, not raw ISIN, so a split that issued a
    # new ISIN still scales the old rows and a later dividend on the new
    # ISIN reaches back across the change. Raw ISINs are restored on output.
    from pipeline.instrument import remap_isin, restore_isin

    if chain is None:
        chain = pl.DataFrame(schema={"isin": pl.Utf8, "chain_isin": pl.Utf8})
    # Rows still without an ISIN (2010 and 2011 symbols that never reach the cutover, and derived
    # splits on them) are keyed by symbol, so they are adjusted as their own series.
    def keyed(df: pl.DataFrame) -> pl.DataFrame:
        return remap_isin(df, chain).with_columns(
            isin=pl.coalesce("isin", pl.concat_str([pl.lit("sym:"), pl.col("symbol")]))
        )

    keyed_lookup = keyed(lookup)
    keyed_actions = keyed(actions).drop("_isin_raw").with_columns(symbol="filed_symbol")
    factors, audit = compute_action_factors_with_audit(keyed_actions, keyed_lookup)
    # The sidecar names the ISIN the parent traded under on the ex-date session, not the chain id.
    traded = keyed_lookup.select(
        "isin", session_date="date", _traded=pl.col("_isin_raw").cast(pl.Utf8)
    ).unique(["isin", "session_date"], keep="first")
    audit = (
        audit.join(traded, on=["isin", "session_date"], how="left")
        .with_columns(chain_isin=pl.col("isin"), isin=pl.coalesce("_traded", "isin"))
        .drop("_traded")
    )
    adjusted = restore_isin(back_adjust(keyed(prices), factors))
    out_path = out_dir / f"{ex.lower()}_{year}.parquet"
    adjusted.write_parquet(out_path)
    summary.add_row(ex, str(year), str(prices.height), str(actions.height),
                    str(adjusted.height), str(out_path))
    return audit.with_columns(exchange=pl.lit(ex)).select("exchange", *audit.columns)


symbol_history_app = typer.Typer(
    name="symbol-history",
    help="Build per-ISIN symbol-history intervals from bhavcopy series.",
    no_args_is_help=True,
)
app.add_typer(symbol_history_app)


@symbol_history_app.command("build")
def symbol_history_build(
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to build", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    prices_dir: Annotated[
        Path,
        typer.Option("--prices-dir", help="Root of partitioned bhavcopy parquet"),
    ] = DEFAULT_OUT_DIR,
    out_dir: Annotated[
        Path,
        typer.Option("--out-dir", help="Directory for symbol-history parquet"),
    ] = DEFAULT_SYMBOL_HISTORY_DIR,
    actions_dir: Annotated[
        Optional[Path],
        typer.Option("--actions-dir", help="Actions parquet; its ISINs anchor symbols delisted before 2012"),
    ] = None,
) -> None:
    """Scan all bhavcopy years for an exchange, emit symbol-history parquet.

    Output is a single file per exchange (`<out-dir>/<ex>.parquet`) covering
    the full price history on disk: one row per (isin, contiguous symbol run).
    """
    _banner()
    exchanges = _exchanges(exchange)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = Table(title="symbol-history build", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Price files", justify="right")
    summary.add_column("Price rows", justify="right")
    summary.add_column("Intervals", justify="right", style="green")
    summary.add_column("Output", style="dim")

    for ex in exchanges:
        files = sorted((prices_dir / ex.lower()).rglob("*.parquet"))
        if not files:
            console.print(f"[yellow]skip[/yellow] {ex}: no bhavcopy parquet under "
                          f"{prices_dir / ex.lower()}")
            continue

        prices = _read_bhavcopy_mixed(files)
        from pipeline.isin_backfill import apply_isin_anchors, isin_anchors

        prices = apply_isin_anchors(prices, isin_anchors(prices, _action_isins(actions_dir, ex)))
        history = build_symbol_history(prices, ex)
        out_path = out_dir / f"{ex.lower()}.parquet"
        history.write_parquet(out_path)
        summary.add_row(ex, str(len(files)), str(prices.height),
                        str(history.height), str(out_path))

    console.print(summary)


metrics_app = typer.Typer(
    name="metrics",
    help="Build derived metrics (returns + rolling) from back-adjusted prices.",
    no_args_is_help=True,
)
app.add_typer(metrics_app)


@metrics_app.command("build")
def metrics_build(
    year: Annotated[
        Optional[int],
        typer.Option("--year", help="Calendar year to build (omit with --all-years)"),
    ] = None,
    all_years: Annotated[
        bool,
        typer.Option("--all-years", help="Build metrics for every adjusted year on disk"),
    ] = False,
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to build", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    adjusted_dir: Annotated[
        Path,
        typer.Option("--adjusted-dir", help="Directory containing per-year adjusted parquet"),
    ] = DEFAULT_PRICES_ADJUSTED_DIR,
    out_dir: Annotated[
        Path,
        typer.Option("--out-dir", help="Directory for per-year metrics parquet"),
    ] = DEFAULT_METRICS_DIR,
    slices_dir: Annotated[
        Optional[Path],
        typer.Option(
            "--slices-dir",
            help="Also write one file per calendar month, `<ex>_YYYY-MM.parquet`, "
            "sorted by date in a single row group. The API screener reads these "
            "for historical dates: about 4 MB instead of a 50 MB year file.",
        ),
    ] = None,
) -> None:
    """Build per-year metrics parquet (returns + rolling windows).

    Output is `<out-dir>/<ex>_<year>.parquet`, one row per (isin, date)
    in `<year>`. Always reads ALL prior years for the same exchange
    even when building a single year, because rolling windows (up to
    252 trading days) need a full lookback to populate.
    """
    _banner()
    if all_years and year is not None:
        raise typer.BadParameter("--year and --all-years are mutually exclusive")
    if not all_years and year is None:
        raise typer.BadParameter("provide --year YYYY or --all-years")

    exchanges = _exchanges(exchange)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = Table(title="metrics build", border_style="cyan")
    summary.add_column("Exchange", style="bold")
    summary.add_column("Year", justify="right")
    summary.add_column("Rows", justify="right", style="green")
    summary.add_column("Output", style="dim")

    for ex in exchanges:
        files = sorted(adjusted_dir.glob(f"{ex.lower()}_*.parquet"))
        files = [
            p for p in files
            if _year_from_actions_filename(p) is not None
        ]
        if not files:
            console.print(f"[yellow]skip[/yellow] {ex}: no adjusted parquet under {adjusted_dir}")
            continue

        years_on_disk = sorted({_year_from_actions_filename(p) for p in files})
        if all_years:
            target_years = years_on_disk
        else:
            if year not in years_on_disk:
                console.print(
                    f"[yellow]skip[/yellow] {ex} {year}: no adjusted parquet for that year"
                )
                continue
            target_years = [year]

        # Read every available year to seed the 252-day rolling window;
        # filter to target on write.
        full_adjusted = pl.concat(
            [pl.read_parquet(p) for p in files]
        ).select(["isin", "date", "symbol", "adj_close", "volume", "turnover"])

        # Windows run per instrument chain so a face value split (new ISIN)
        # does not restart the 52 week window or fake a 90% one-day return.
        from pipeline.instrument import attach_key, chain_map

        full_adjusted = attach_key(full_adjusted, chain_map(full_adjusted))
        returns = compute_returns(full_adjusted)
        rolling = compute_rolling(full_adjusted).drop(["symbol", "adj_close"])
        metrics = returns.join(rolling, on=["isin", "date"], how="left")

        for y in target_years:
            slice_ = metrics.filter(pl.col("date").dt.year() == y)
            out_path = out_dir / f"{ex.lower()}_{y}.parquet"
            slice_.write_parquet(out_path)
            summary.add_row(ex, str(y), str(slice_.height), str(out_path))

        if slices_dir is not None:
            slices_dir.mkdir(parents=True, exist_ok=True)
            n_slices = 0
            for y in target_years:
                year_rows = metrics.filter(pl.col("date").dt.year() == y)
                for (m,), part in year_rows.with_columns(
                    pl.col("date").dt.month().alias("_m")
                ).partition_by("_m", as_dict=True, maintain_order=True).items():
                    part.drop("_m").sort(["date", "symbol"]).write_parquet(
                        slices_dir / f"{ex.lower()}_{y}-{m:02d}.parquet",
                        row_group_size=1_000_000,
                    )
                    n_slices += 1
            summary.add_row(ex, "months", str(n_slices), str(slices_dir))

        # One-day slice for the newest trading day, so a "what is the market
        # doing today" query (the API screener) reads ~1 MB, not the whole
        # year. Rewritten every run. Skipped by `<ex>_<YYYY>` globs since the
        # suffix is not a year.
        latest_day = metrics["date"].max()
        if latest_day is not None:
            latest = metrics.filter(pl.col("date") == latest_day)
            latest_path = out_dir / f"{ex.lower()}_latest.parquet"
            latest.write_parquet(latest_path)
            summary.add_row(ex, str(latest_day), str(latest.height), str(latest_path))

    console.print(summary)


@app.command()
def reconcile(
    from_date: Annotated[str, typer.Option("--from", help="Start date YYYY-MM-DD")],
    to_date: Annotated[str, typer.Option("--to", help="End date YYYY-MM-DD inclusive")],
    symbols: Annotated[
        str | None,
        typer.Option(
            "--symbols",
            "-s",
            help="Comma-separated symbol list (e.g. NESTLEIND,RELIANCE). Use --top N for auto-pick.",
        ),
    ] = None,
    top: Annotated[
        int | None,
        typer.Option(
            "--top",
            "-n",
            help="Auto-pick top N symbols by mean daily turnover over the date range.",
        ),
    ] = None,
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange (NSE or BSE, not both)", case_sensitive=False),
    ] = ExchangeChoice.NSE,
    adjusted_dir: Annotated[
        Path,
        typer.Option("--adjusted-dir", help="Directory containing per-year adjusted parquet"),
    ] = DEFAULT_PRICES_ADJUSTED_DIR,
    tolerance_pct: Annotated[
        float,
        typer.Option("--tolerance", help="Per-row diff tolerance, percent"),
    ] = 0.5,
    sleep_between: Annotated[
        float,
        typer.Option("--sleep", help="Seconds to wait between Yahoo calls (rate-limit politeness)"),
    ] = 1.5,
) -> None:
    """Compare local adjusted closes against Yahoo's adjusted closes.

    Loads every per-year adjusted parquet that overlaps the requested range,
    filters to the requested symbols, fetches Yahoo's adjclose series for
    each, and reports per-symbol + overall match rate within tolerance.
    """
    _banner()
    if exchange == ExchangeChoice.BOTH:
        raise typer.BadParameter("reconcile takes one exchange at a time")
    ex = exchange.value.lower()
    start = _parse_date(from_date)
    end = _parse_date(to_date)
    if end < start:
        raise typer.BadParameter("--to must be on or after --from")

    if (symbols is None) == (top is None):
        raise typer.BadParameter("provide exactly one of --symbols or --top")

    years = list(range(start.year, end.year + 1))
    parquet_paths = [adjusted_dir / f"{ex.lower()}_{y}.parquet" for y in years]
    existing = [p for p in parquet_paths if p.exists()]
    if not existing:
        console.print(f"[red]error[/red] no adjusted parquet found for years {years} in {adjusted_dir}")
        raise typer.Exit(code=1)

    ours_full = pl.concat([pl.read_parquet(p) for p in existing])
    ours_full = ours_full.filter(
        (pl.col("date") >= start) & (pl.col("date") <= end)
    )

    if top is not None:
        # Rank by mean daily turnover across the requested window. Filters
        # out illiquid names that would dominate Yahoo failures without
        # actually reflecting "important" stocks.
        ranked = (
            ours_full.group_by("symbol")
            .agg(mean_turnover=pl.col("turnover").mean())
            .sort("mean_turnover", descending=True)
            .head(top)
        )
        sym_list = ranked["symbol"].to_list()
        console.print(f"[dim]top {len(sym_list)} symbols by mean turnover selected[/dim]")
    else:
        sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
        if not sym_list:
            raise typer.BadParameter("--symbols must contain at least one symbol")

    table = Table(title=f"reconcile vs Yahoo  ({ex} {start} → {end}, ±{tolerance_pct}%)",
                  border_style="cyan")
    table.add_column("Symbol", style="bold")
    table.add_column("Rows", justify="right")
    table.add_column("Within tol", justify="right", style="green")
    table.add_column("Max diff %", justify="right")
    table.add_column("Mean diff %", justify="right")

    stats_list = []
    for i, sym in enumerate(sym_list):
        ours = ours_full.filter(pl.col("symbol") == sym).select(["date", "adj_close"])
        if ours.height == 0:
            console.print(f"[yellow]skip[/yellow] {sym}: no rows in adjusted parquet")
            continue
        try:
            ref = fetch_yahoo_adjusted(sym, ex, start, end)
        except YahooFetchError as e:
            console.print(f"[red]yahoo fail[/red] {sym}: {e}")
            continue
        s = reconcile_symbol(sym, ours, ref, tolerance_pct=tolerance_pct)
        stats_list.append(s)
        within_color = "green" if s.pct_within_tol >= 99.0 else "yellow" if s.pct_within_tol >= 95.0 else "red"
        table.add_row(
            sym,
            str(s.rows_compared),
            f"[{within_color}]{s.pct_within_tol:.2f}%[/{within_color}]",
            f"{s.max_abs_diff_pct:.3f}",
            f"{s.mean_abs_diff_pct:.3f}",
        )
        if i < len(sym_list) - 1:
            time.sleep(sleep_between)

    console.print(table)

    if stats_list:
        result = summarize(stats_list)
        body = (
            f"[bold]symbols[/bold]   {len(stats_list)}\n"
            f"[bold]rows[/bold]      {result.overall_rows}\n"
            f"[bold]overall[/bold]   {result.overall_pct_within_tol:.2f}% within ±{tolerance_pct}%"
        )
        color = "green" if result.overall_pct_within_tol >= 99.0 else "yellow"
        console.print(Panel.fit(body, border_style=color))


@app.command("publish-r2")
def publish_r2(
    data_dir: Annotated[
        Path, typer.Option("--data-dir", help="Local parquet root to push")
    ] = DEFAULT_OUT_DIR,
    bucket: Annotated[
        str, typer.Option("--bucket", help="R2 bucket name")
    ] = DEFAULT_R2_BUCKET,
    prefix: Annotated[
        str,
        typer.Option("--prefix", help="Optional key prefix inside the bucket"),
    ] = "",
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="List files, do not upload"),
    ] = False,
) -> None:
    """Push partitioned parquet under DATA_DIR to a Cloudflare R2 bucket.

    Credentials come from env: R2_ENDPOINT, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY.
    Idempotent: files whose remote ETag matches local md5 are skipped.
    """
    _banner()
    try:
        result = publish_to_r2(
            data_dir,
            bucket=bucket,
            prefix=prefix,
            dry_run=dry_run,
        )
    except PublishR2Error as e:
        console.print(f"[red]publish-r2 failed[/red]: {e}")
        raise typer.Exit(code=1) from e

    total_mb = result.total_bytes / 1024 / 1024
    up_mb = result.uploaded_bytes / 1024 / 1024
    body = (
        f"[bold]bucket[/bold]     {result.bucket}\n"
        f"[bold]files[/bold]      {result.file_count}  ({total_mb:.2f} MB)\n"
        f"[bold]uploaded[/bold]   {result.uploaded_count}  ({up_mb:.2f} MB)\n"
        f"[bold]skipped[/bold]    {result.skipped_count}  [dim](etag match)[/dim]"
    )
    if dry_run:
        body += "\n[yellow]dry-run, nothing uploaded[/yellow]"
    console.print(Panel.fit(body, border_style="green" if not dry_run else "yellow"))


@app.command("export-json")
def export_json(
    prices_dir: Annotated[
        Path, typer.Option("--prices-dir", help="Root of bhavcopy parquet (nse/, bse/)")
    ] = DEFAULT_OUT_DIR,
    actions_dir: Annotated[
        Optional[Path], typer.Option("--actions-dir", help="Directory of actions parquet; omit to skip")
    ] = None,
    out_dir: Annotated[
        Path, typer.Option("--out-dir", help="Output root; files land under <out>/api/v1/...")
    ] = Path("data/api"),
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to export", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    snapshot_years: Annotated[
        str,
        typer.Option(
            "--snapshot-years",
            help="`current` (default), `all`, or comma-separated years. "
            "Past snapshots never change, so the daily cron only rewrites this year.",
        ),
    ] = "current",
    only: Annotated[
        str,
        typer.Option("--only", help="Comma list of ohlcv,snapshot,actions (default all)"),
    ] = "ohlcv,snapshot,actions",
) -> None:
    """Pre-render tej-api free-tier JSON (ohlcv, snapshot, actions) for edge serving."""
    from pipeline.export_json import ExportError, export_api_json

    _banner()
    if snapshot_years == "all":
        years = None
    elif snapshot_years == "current":
        years = [date.today().year]
    else:
        years = [int(y) for y in snapshot_years.split(",") if y.strip()]
    try:
        res = export_api_json(
            prices_dir=prices_dir,
            actions_dir=actions_dir,
            out_dir=out_dir,
            exchanges=_exchanges(exchange),
            snapshot_years=years,
            only=[k.strip() for k in only.split(",") if k.strip()],
        )
    except ExportError as e:
        console.print(f"[red]export-json failed[/red]: {e}")
        raise typer.Exit(code=1) from e
    console.print(Panel.fit(
        f"[bold]out[/bold]        {out_dir}\n"
        f"[bold]ohlcv[/bold]      {res.ohlcv_files} files\n"
        f"[bold]snapshot[/bold]   {res.snapshot_files} files\n"
        f"[bold]actions[/bold]    {res.action_files} files",
        border_style="green",
    ))


universe_app = typer.Typer(
    name="universe",
    help="Point-in-time liquidity universes (survivorship-bias-free).",
    no_args_is_help=True,
)
app.add_typer(universe_app)


@universe_app.command("build")
def universe_build(
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to build", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    prices_dir: Annotated[
        Path,
        typer.Option("--prices-dir", help="Root of partitioned bhavcopy parquet"),
    ] = DEFAULT_OUT_DIR,
    out_dir: Annotated[
        Path,
        typer.Option("--out-dir", help="Directory for universe parquet"),
    ] = DEFAULT_UNIVERSE_DIR,
    top_n: Annotated[
        int, typer.Option("--top-n", help="Members kept per rebalance"),
    ] = 500,
) -> None:
    """Monthly top-N by trailing 63-day turnover, one file per exchange.

    Output `<out-dir>/<ex>_liquid.parquet`. Rebuilt from the full price
    history every run; membership on a rebalance date only uses data up to
    that date, so delisted names remain in the months they qualified for.
    """
    from pipeline.export_json import read_bhavcopy
    from pipeline.universe import build_universe

    _banner()
    out_dir.mkdir(parents=True, exist_ok=True)
    for ex in _exchanges(exchange):
        paths = sorted((prices_dir / ex.lower()).rglob("*.parquet"))
        if not paths:
            console.print(f"[red]no bhavcopy parquet under {prices_dir / ex.lower()}[/red]")
            raise typer.Exit(code=1)
        from pipeline.instrument import chain_map
        from pipeline.isin_backfill import apply_isin_anchors, isin_anchors

        prices = read_bhavcopy(paths)
        # Chains need the backfilled ISINs so pre-2012 rows link up too;
        # the universe itself is built on the raw rows (isin as reported).
        keyed = apply_isin_anchors(prices, isin_anchors(prices))
        uni = build_universe(prices, ex, top_n=top_n, chain=chain_map(keyed))
        out = out_dir / f"{ex.lower()}_liquid.parquet"
        uni.write_parquet(out, compression="zstd")
        n_rb = uni["rebalance_date"].n_unique() if not uni.is_empty() else 0
        console.print(Panel.fit(
            f"[bold]exchange[/bold]    {ex}\n"
            f"[bold]rebalances[/bold]  {n_rb}\n"
            f"[bold]rows[/bold]        {uni.height}\n"
            f"[bold]out[/bold]         {out}",
            border_style="green",
        ))


@app.command("pull-r2")
def pull_r2(
    prefix: Annotated[
        list[str],
        typer.Option(
            "--prefix",
            help="R2 key prefix to mirror down (repeatable, e.g. `--prefix nse/`)",
        ),
    ],
    data_dir: Annotated[
        Path, typer.Option("--data-dir", help="Local parquet root to pull into")
    ] = DEFAULT_OUT_DIR,
    bucket: Annotated[
        str, typer.Option("--bucket", help="R2 bucket name")
    ] = DEFAULT_R2_BUCKET,
) -> None:
    """Mirror R2 parquet under the given prefixes into DATA_DIR.

    Local-wins: files already present on disk are never overwritten. The
    daily cron uses this to seed full price + actions history before the
    all-years derived builds (symbol-history, adjust, metrics), which
    otherwise see only the single day fetched in that run.

    Credentials come from env: R2_ENDPOINT, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY.
    """
    _banner()
    try:
        result = pull_from_r2(data_dir, prefixes=list(prefix), bucket=bucket)
    except PublishR2Error as e:
        console.print(f"[red]pull-r2 failed[/red]: {e}")
        raise typer.Exit(code=1) from e

    dl_mb = result.downloaded_bytes / 1024 / 1024
    console.print(Panel.fit(
        f"[bold]bucket[/bold]       {result.bucket}\n"
        f"[bold]listed[/bold]       {result.listed_count}\n"
        f"[bold]downloaded[/bold]   {result.downloaded_count}  ({dl_mb:.2f} MB)\n"
        f"[bold]skipped[/bold]      {result.skipped_count}  [dim](local wins)[/dim]",
        border_style="green",
    ))


@app.command()
def compact(
    year: Annotated[
        int, typer.Option("--year", help="Past year to compact (do not compact the current year)")
    ],
    exchange: Annotated[
        ExchangeChoice,
        typer.Option("--exchange", "-e", help="Exchange to compact", case_sensitive=False),
    ] = ExchangeChoice.BOTH,
    data_dir: Annotated[
        Path, typer.Option("--data-dir", help="Local parquet root")
    ] = DEFAULT_OUT_DIR,
    delete_dailies: Annotated[
        bool,
        typer.Option(
            "--delete-dailies/--keep-dailies",
            help="Remove month=*/date=*.parquet files after writing the rollup",
        ),
    ] = True,
    from_r2: Annotated[
        bool,
        typer.Option(
            "--from-r2",
            help="Download daily files from R2 instead of reading local. Needed on "
            "ephemeral runners that do not carry historical data on disk.",
        ),
    ] = False,
    bucket: Annotated[
        str,
        typer.Option("--bucket", help="R2 bucket name (only used with --from-r2)"),
    ] = DEFAULT_R2_BUCKET,
    prefix: Annotated[
        str,
        typer.Option(
            "--prefix",
            help="R2 key prefix of DATA_DIR (only used with --from-r2), "
            "e.g. `delivery` with `--data-dir data/out/delivery`",
        ),
    ] = "",
    refresh: Annotated[
        bool,
        typer.Option(
            "--refresh",
            help="Rebuild the rollup even if it already exists. Use for the "
            "current year so each new daily file lands in the rollup the same "
            "evening it is fetched.",
        ),
    ] = False,
) -> None:
    """Compact one year of daily bhavcopy files into a single rollup parquet.

    Reads `<data-dir>/<ex>/year=YYYY/month=*/date=*.parquet`, writes
    `<data-dir>/<ex>/year=YYYY/<ex>_<YYYY>.parquet`, then optionally deletes
    the daily files. Run this once at the start of each new year for the
    just-closed year, to cut R2 LIST overhead for long-range queries.
    Idempotent: skips if the rollup already exists. `--prefix` points
    `--from-r2` at a tree below the bucket root, such as `delivery/`.
    """
    _banner()
    table = Table(title=f"compact year={year}", border_style="cyan")
    table.add_column("Exchange", style="bold")
    table.add_column("Source", justify="right")
    table.add_column("Rows", justify="right", style="green")
    table.add_column("Rollup", style="dim")
    table.add_column("Action")

    for ex in _exchanges(exchange):
        year_dir = data_dir / ex.lower() / f"year={year}"
        rollup_path = year_dir / f"{ex.lower()}_{year}.parquet"
        if rollup_path.exists() and not refresh:
            table.add_row(
                ex, "-", "-", str(rollup_path), "[yellow]rollup exists, skip[/yellow]"
            )
            continue
        # When refreshing, drop the stale rollup before reading inputs so
        # --from-r2 does not double-count.
        if rollup_path.exists() and refresh:
            rollup_path.unlink()

        if from_r2:
            paths_to_read, n_sources, cleanup = _fetch_year_dailies_from_r2(
                bucket=bucket, exchange=ex, year=year, prefix=prefix
            )
        else:
            if not year_dir.exists():
                table.add_row(ex, "-", "-", "-", "[yellow]no data[/yellow]")
                continue
            daily_files = sorted(year_dir.glob("month=*/date=*.parquet"))
            paths_to_read = [str(p) for p in daily_files]
            n_sources = len(daily_files)
            cleanup = lambda: None  # noqa: E731

        try:
            if not paths_to_read:
                table.add_row(ex, "0", "0", "-", "[yellow]no dailies[/yellow]")
                continue
            # Rollup + daily files mix schemas (see _read_bhavcopy_mixed);
            # the current-year refresh reads both, so normalise per-file.
            df = _read_bhavcopy_mixed(paths_to_read)
            # Re-add year + month as REAL columns so queries that filter on
            # them work across both the rollup (no hive month=/date= dir) and
            # daily files (where year/month live in the path).
            df = df.with_columns(
                pl.col("date").dt.year().alias("year"),
                pl.col("date").dt.month().alias("month"),
            )
            # When --from-r2 includes the existing rollup AND any new daily
            # files (current-year refresh path), the same (symbol, date) can
            # show up twice. Drop duplicates so we keep one row per cell.
            # An F&O tree has many contracts per (symbol, date), so its key
            # is the whole contract.
            key = FO_KEY if "expiry" in df.columns else ["symbol", "date"]
            df = df.unique(subset=key, keep="first")
            # Sort by (symbol, date) so parquet row-group min/max stats on
            # `symbol` cluster tightly. Single-symbol OHLCV queries can then
            # skip every row group whose symbol range excludes the target,
            # turning a ~30 MB-per-year scan into ~50 kB per year.
            df = df.sort(["symbol", "date", *(c for c in key if c not in ("symbol", "date"))], nulls_last=True)
            rollup_path.parent.mkdir(parents=True, exist_ok=True)
            df.write_parquet(rollup_path, compression="zstd")
        finally:
            cleanup()

        action = "[green]wrote rollup[/green]"
        if delete_dailies and not from_r2:
            for p in year_dir.glob("month=*/date=*.parquet"):
                p.unlink()
            for month_dir in year_dir.glob("month=*"):
                try:
                    month_dir.rmdir()
                except OSError:
                    pass
            action += " [dim]+ deleted local dailies[/dim]"
        table.add_row(
            ex, f"{n_sources}" if not from_r2 else f"{n_sources} (r2)",
            f"{df.height:,}", str(rollup_path), action,
        )

    console.print(table)


def _fetch_year_dailies_from_r2(
    bucket: str, exchange: str, year: int, prefix: str = "",
) -> tuple[list[str], int, Any]:
    """Download every bhavcopy key for one year + exchange to a temp dir.

    Includes BOTH the rollup (`year=YYYY/<ex>_<YYYY>.parquet`, if present)
    AND any daily files (`year=YYYY/month=*/date=*.parquet`). The compact
    caller dedupes by (symbol, date) so the rollup's pre-existing rows are
    not double-counted when a daily file overlaps. This shape lets the daily
    cron refresh the current year's rollup safely: today's new daily file
    plus the existing rollup are merged into the next rollup.

    Returns (list-of-local-paths, count, cleanup-callable). The caller must
    invoke cleanup() in a finally block.
    """
    import tempfile
    from concurrent.futures import ThreadPoolExecutor

    from pipeline.publish_r2 import _build_client

    s3 = _build_client(None, None, None)
    year_prefix = f"{exchange.lower()}/year={year}/"
    if prefix:
        year_prefix = f"{prefix.strip('/')}/{year_prefix}"
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=year_prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                keys.append(obj["Key"])

    tmp = tempfile.mkdtemp(prefix=f"compact-{exchange.lower()}-{year}-")
    tmp_path = Path(tmp)
    local_paths: list[str] = []

    def _download_one(key: str) -> str:
        # Flatten subdirs into the temp dir; we read them all into one
        # frame and dedupe, so original layout does not matter.
        lp = tmp_path / Path(key).name
        s3.download_file(bucket, key, str(lp))
        return str(lp)

    if keys:
        with ThreadPoolExecutor(max_workers=8) as pool:
            local_paths = list(pool.map(_download_one, keys))

    def cleanup() -> None:
        import shutil

        shutil.rmtree(tmp_path, ignore_errors=True)

    return local_paths, len(local_paths), cleanup


@app.command("combine")
def combine(
    src: Annotated[Path, typer.Option("--src", help="Directory of parquet files to join")],
    out: Annotated[Path, typer.Option("--out", help="Single parquet file to write")],
    first_year: Annotated[int, typer.Option("--first-year", help="Fail unless every year from here on has rows")],
    date_col: Annotated[str, typer.Option("--date-col", help="Date column to sort by after symbol")] = "date",
) -> None:
    """Join year files into one symbol-sorted file, so the API reads one stock's
    whole history from one object instead of one per year."""
    _banner()
    paths = sorted(src.rglob("*.parquet"))
    if not paths:
        console.print(f"[red]no parquet under {src}[/red]")
        raise typer.Exit(code=1)
    df = pl.concat([pl.read_parquet(p, hive_partitioning=False) for p in paths], how="diagonal_relaxed")
    years = set(df[date_col].drop_nulls().dt.year().unique())
    gaps = sorted(set(range(first_year, max(years, default=first_year) + 1)) - years)
    if gaps:
        console.print(f"[red]not written, no rows for {', '.join(map(str, gaps))}[/red]")
        raise typer.Exit(code=1)
    out.parent.mkdir(parents=True, exist_ok=True)
    df.sort(["symbol", date_col], maintain_order=True).write_parquet(out, compression="zstd", row_group_size=50_000)
    console.print(f"{out}: {df.height} rows from {len(paths)} files")


@app.command("r2-prune")
def r2_prune(
    prefix: Annotated[
        str,
        typer.Option(
            "--prefix",
            help="R2 key prefix to delete recursively (eg `nse/year=2010/month=`)",
        ),
    ],
    bucket: Annotated[
        str, typer.Option("--bucket", help="R2 bucket name")
    ] = DEFAULT_R2_BUCKET,
    dry_run: Annotated[
        bool, typer.Option("--dry-run", help="List would-be-deleted keys without deleting")
    ] = False,
    yes: Annotated[
        bool, typer.Option("--yes", help="Skip the are-you-sure prompt for non-dry-run")
    ] = False,
) -> None:
    """Delete every R2 object under a prefix. Use AFTER compacting a year to
    drop the now-redundant daily bhavcopy keys.

    Refuses prefixes without a `/` so a typo cannot wipe the bucket.
    """
    _banner()
    if not dry_run and not yes:
        confirm = typer.confirm(
            f"This will permanently delete every object under r2://{bucket}/{prefix}. Continue?"
        )
        if not confirm:
            raise typer.Exit(code=1)
    try:
        res = prune_r2_prefix(prefix, bucket=bucket, dry_run=dry_run)
    except PublishR2Error as e:
        console.print(f"[red]r2-prune failed[/red] {e}")
        raise typer.Exit(code=1) from e
    console.print(
        Panel.fit(
            f"[bold]bucket[/bold]   {res.bucket}\n"
            f"[bold]prefix[/bold]   {res.prefix}\n"
            f"[bold]deleted[/bold]  {res.deleted_count}"
            + ("\n[yellow]dry-run, nothing deleted[/yellow]" if dry_run else ""),
            border_style="green" if not dry_run else "yellow",
        )
    )


@app.command()
def version() -> None:
    """Print version and exit."""
    console.print(f"tej-bazaar [bold cyan]{__version__}[/bold cyan]")


def _date_from_path(p: Path) -> date:
    # date=YYYY-MM-DD.parquet → YYYY-MM-DD
    stem = p.stem  # "date=2025-04-30"
    return _parse_date(stem.split("=", 1)[1])


def _dates_on_disk(root: Path) -> set[date]:
    """Dates under a partitioned tree: daily file names plus the rows of year rollups."""
    if not root.exists():
        return set()
    have = {_date_from_path(p) for p in root.rglob("date=*.parquet")}
    # Rollups sit directly in year=YYYY/; dailies one level down in month=MM/.
    for p in root.rglob("year=*/*.parquet"):
        have.update(pl.read_parquet(p, columns=["date"])["date"].to_list())
    return have


def _year_from_actions_filename(p: Path) -> int | None:
    # Annual cron files are named `<exchange>_<YYYY>.parquet`. Range files
    # like `<exchange>_<YYYYMMDD>_<YYYYMMDD>.parquet` are skipped here.
    stem = p.stem
    parts = stem.rsplit("_", 1)
    if len(parts) != 2 or not parts[1].isdigit() or len(parts[1]) != 4:
        return None
    return int(parts[1])


register_indices(app)
register_shareholding(app)
register_results(app)


def main() -> None:
    app()


status_app = typer.Typer(
    name="status",
    help="Pipeline freshness record served at api.tejhq.dev/v1/status.",
    no_args_is_help=True,
)
app.add_typer(status_app)


@status_app.command("write")
def status_write(
    trading_date: Annotated[str, typer.Option("--trading-date", help="Trading date YYYY-MM-DD")],
    stage: Annotated[str, typer.Option("--stage", help="prices or derived")],
    out: Annotated[Path, typer.Option("--out", help="Where to write status.json")],
    run_url: Annotated[
        str | None, typer.Option("--run-url", help="GitHub Actions run URL for this publish")
    ] = None,
    prices_published_at: Annotated[
        str | None,
        typer.Option("--prices-published-at", help="RFC3339 UTC time the prices job published"),
    ] = None,
) -> None:
    """Write the JSON the API serves as /v1/status.

    The prices job writes it right after the day's bhavcopy is on R2; the
    derived job rewrites it with `derived_published_at` set once actions,
    adjusted prices, metrics and the universe are published. A stale
    `trading_date` is the honest signal that a run was missed.
    """
    import json

    if stage not in ("prices", "derived"):
        raise typer.BadParameter("--stage must be prices or derived")
    try:
        date.fromisoformat(trading_date)
    except ValueError as e:
        raise typer.BadParameter("--trading-date must be YYYY-MM-DD") from e
    now = datetime.now(tz=__import__("datetime").timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = {
        "trading_date": trading_date,
        "stage": stage,
        "prices_published_at": prices_published_at or (now if stage == "prices" else None),
        "derived_published_at": now if stage == "derived" else None,
        "run_url": run_url,
        "generated_at": now,
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(body, separators=(",", ":")) + "\n", encoding="utf-8")
    console.print(f"[green]status[/green] {stage} {trading_date} -> {out}")


if __name__ == "__main__":
    main()
