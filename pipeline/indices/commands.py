"""CLI commands for index membership: daily snapshot and the backfill build."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated

import polars as pl
import typer
from rich.console import Console
from rich.table import Table

from pipeline.indices.catalog import INDICES
from pipeline.indices.fetch import PoliteFetcher
from pipeline.indices.membership import (
    CHANGES_SCHEMA,
    EVENTS_SCHEMA,
    apply_changes,
    membership_path,
    merge_changes,
    read_table,
    refine,
    write_table,
)
from pipeline.indices.reconstruct import MEMBERSHIP_SCHEMA
from pipeline.indices.snapshot import (
    diff_snapshots,
    previous_snapshot,
    take_snapshot,
    write_snapshot,
)

IST = timezone(timedelta(hours=5, minutes=30))
console = Console()


def _date(s: str | None) -> date:
    if not s:
        return datetime.now(IST).date()
    try:
        return date.fromisoformat(s)
    except ValueError as e:
        raise typer.BadParameter(f"date must be YYYY-MM-DD ({e})") from e


def indices_snapshot(
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Publishable root; writes under indices/")] = Path("data/out"),
    raw_dir: Annotated[Path, typer.Option("--raw-dir", help="Raw cache root; CSVs under constituents/<date>/")] = Path("data/raw/indices"),
    on: Annotated[str | None, typer.Option("--date", help="Snapshot date YYYY-MM-DD, default today IST")] = None,
) -> None:
    """Fetch every tracked constituent list, store dated raw copies, diff against the previous snapshot.

    Writes indices/snapshots/year=Y/date=D.parquet, indices/raw_csv/..., appends to
    indices/changes.parquet and rolls indices/membership.parquet forward. An index
    that fails to fetch or parse is carried forward untouched and makes the
    command exit 2 after everything else is written.
    """
    d = _date(on)
    raw = raw_dir
    fetcher = PoliteFetcher(log_path=raw / "fetch.log")
    snap = take_snapshot(d, fetcher, raw, INDICES)
    if snap.members.height == 0:
        console.print("[red]indices snapshot: every list failed[/red]")
        for k, v in snap.failed.items():
            console.print(f"  {k}: {v}")
        raise typer.Exit(1)
    write_snapshot(data_dir, snap)
    prev = previous_snapshot(data_dir, d)
    mpath = membership_path(data_dir)
    membership = read_table(mpath, MEMBERSHIP_SCHEMA)
    events = read_table(data_dir / "indices" / "events.parquet", EVENTS_SCHEMA)
    changes = pl.DataFrame(schema=CHANGES_SCHEMA)
    suspect: dict[str, str] = {}
    if prev is not None and membership.height:
        raw_changes, suspect = diff_snapshots(prev, snap.members)
        changes = refine(raw_changes, events)
    membership = apply_changes(membership, changes, snap.members.filter(~pl.col("index").is_in(sorted(suspect))))
    write_table(membership, mpath)
    cpath = data_dir / "indices" / "changes.parquet"
    write_table(merge_changes(read_table(cpath, CHANGES_SCHEMA), changes), cpath)
    t = Table(title=f"indices snapshot {d}")
    for c in ("index", "members", "out", "in"):
        t.add_column(c)
    for spec in INDICES:
        n = snap.members.filter(pl.col("index") == spec.name).height
        ch = changes.filter(pl.col("index") == spec.name)
        outs = ",".join(ch.filter(pl.col("action") == "out")["symbol"].to_list())
        ins = ",".join(ch.filter(pl.col("action") == "in")["symbol"].to_list())
        t.add_row(spec.name, str(n) if n else "[red]failed[/red]", outs, ins)
    console.print(t)
    console.print(f"previous snapshot: {prev['date'][0] if prev is not None and prev.height else 'none'}; membership rows {membership.height}")
    for k, v in suspect.items():
        console.print(f"[yellow]suspect churn, not applied[/yellow] {k}: {v}")
    for k, v in snap.failed.items():
        console.print(f"[red]failed[/red] {k}: {v}")
    if snap.failed or suspect:
        raise typer.Exit(2)


def indices_build(
    since: Annotated[str, typer.Option("--since", help="Earliest date to reconstruct")] = "2010-01-01",
    data_dir: Annotated[Path, typer.Option("--data-dir", help="Publishable root holding indices/snapshots/")] = Path("data/out"),
    raw_dir: Annotated[Path, typer.Option("--raw-dir", help="Raw cache root (releases, wayback, reference files)")] = Path("data/raw/indices"),
    symbol_history: Annotated[Path, typer.Option("--symbol-history", help="NSE symbol history parquet")] = Path("data/out/symbol_history/nse.parquet"),
    prices_dir: Annotated[Path | None, typer.Option("--prices-dir", help="Adjusted prices dir with nse_*.parquet, for company names")] = None,
    wayback_fetch: Annotated[bool, typer.Option("--wayback-fetch/--no-wayback-fetch", help="Fetch new Wayback captures (slow, polite)")] = False,
    wayback_limit: Annotated[int, typer.Option("--wayback-limit", help="Captures per index when fetching")] = 25,
    offline: Annotated[bool, typer.Option("--offline", help="Use only cached files")] = False,
    refresh_index: Annotated[bool, typer.Option("--refresh-index", help="Re-fetch the press release list")] = False,
    only: Annotated[str | None, typer.Option("--indices", help="Comma-separated index names, default all")] = None,
) -> None:
    """Reconstruct point-in-time membership from press releases, walking back from the earliest snapshot.

    Writes indices/membership.parquet, indices/validation.parquet and
    indices/events.parquet under --data-dir and a text report under
    --raw-dir/indices/build_report.txt.
    """
    from pipeline.indices.build import build
    from pipeline.indices.wayback import cdx_rows, fetch_captures, local_captures, pick

    raw = raw_dir
    fetcher = None if offline else PoliteFetcher(log_path=raw / "fetch.log")
    wb = raw / "wayback"
    if wayback_fetch and fetcher is not None:
        rows = cdx_rows(fetcher, wb)
        picks = {idx: pick(rows, idx, _date(since) - timedelta(days=180), wayback_limit) for idx in ("NIFTY 50", "NIFTY NEXT 50", "NIFTY 100", "NIFTY 200", "NIFTY 500", "NIFTY BANK")}
        fetch_captures(fetcher, wb, picks, log=console.print)
    names = None
    if prices_dir is not None:
        files = sorted(prices_dir.glob("nse_*.parquet"))
        if files:
            names = (
                pl.scan_parquet(files).select("isin", "name").filter(pl.col("name").is_not_null() & (pl.col("name") != ""))
                .unique().collect()
            )
    res = build(
        since=_date(since),
        out_dir=data_dir,
        raw_dir=raw,
        history_path=symbol_history,
        fetcher=fetcher,
        captures=local_captures(wb),
        names=names,
        indices=tuple(x.strip() for x in only.split(",")) if only else None,
        refresh_index=refresh_index,
        log=console.print,
    )
    write_table(res.membership, membership_path(data_dir))
    write_table(res.validation, data_dir / "indices" / "validation.parquet")
    write_table(res.events, data_dir / "indices" / "events.parquet")
    (raw / "build_report.txt").write_text("\n".join(res.report) + "\n")
    t = Table(title="validation against Wayback captures")
    for c in ("index", "captures", "matched", "expected", "rate", "worst"):
        t.add_column(c)
    v = res.validation
    for idx in sorted(set(v["index"])) if v.height else []:
        x = v.filter(pl.col("index") == idx)
        m, e = int(x["matched"].sum()), int(x["expected"].sum())
        worst = x.with_columns((pl.col("matched") / pl.col("expected")).alias("r")).sort("r").row(0, named=True)
        t.add_row(idx, str(x.height), str(m), str(e), f"{100 * m / max(e, 1):.1f}%", f"{worst['snapshot_date']} {worst['matched']}/{worst['expected']}")
    console.print(t)
    for line in res.report:
        if not line.startswith("  "):
            console.print(line)
    console.print(f"membership rows {res.membership.height} -> {membership_path(data_dir)}")


def register(app: typer.Typer) -> None:
    app.command("indices-snapshot")(indices_snapshot)
    app.command("indices-build")(indices_build)
