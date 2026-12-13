"""Daily snapshot of NSE index constituent lists and the diff into change events."""

from __future__ import annotations

import csv
import hashlib
import io
import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import polars as pl

from pipeline.indices.catalog import INDICES, IndexSpec
from pipeline.indices.fetch import IndicesFetchError, PoliteFetcher

SNAPSHOT_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.Date,
    "index": pl.Utf8,
    "company": pl.Utf8,
    "industry": pl.Utf8,
    "symbol": pl.Utf8,
    "series": pl.Utf8,
    "isin": pl.Utf8,
    "isin_key": pl.Utf8,
}
RAW_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.Date,
    "index": pl.Utf8,
    "url": pl.Utf8,
    "sha256": pl.Utf8,
    "content": pl.Binary,
}
CHANGE_SCHEMA: dict[str, pl.DataType] = {
    "date": pl.Date,
    "index": pl.Utf8,
    "action": pl.Utf8,
    "isin": pl.Utf8,
    "isin_key": pl.Utf8,
    "symbol": pl.Utf8,
    "prev_snapshot": pl.Date,
}
ISIN_RE = re.compile(r"^IN[A-Z0-9]{10}$")
MAX_CHURN = 0.5


class ConstituentsError(ValueError):
    """A constituent file did not look like a constituent list."""


def isin_key(isin: str | None) -> str | None:
    """First 9 ISIN characters: issuer plus security type, stable across splits."""
    if not isin:
        return None
    s = isin.strip().upper()
    return s[:9] if ISIN_RE.match(s) else None


def _cell(row: list[str], i: int | None) -> str:
    return row[i].strip() if i is not None and i < len(row) else ""


def parse_constituents(body: bytes, *, skip_dummies: bool = False) -> list[dict[str, str]]:
    """Rows of a `ind_<name>list.csv`. Raises ConstituentsError on anything else.

    `skip_dummies` drops demerger placeholder rows (DUMMY symbols with DUM... pseudo ISINs).
    """
    text = body.decode("utf-8-sig", errors="replace")
    if "<html" in text[:500].lower():
        raise ConstituentsError("got an HTML page")
    rows = list(csv.reader(io.StringIO(text)))
    for k, r in enumerate(rows):  # noqa: B007
        head = [c.strip().lower() for c in r]
        if "symbol" in head:
            break
    else:
        raise ConstituentsError("no Symbol header")

    def col(*names):
        return next((i for i, c in enumerate(head) if any(n in c for n in names)), None)

    si, ii = head.index("symbol"), col("isin")
    ni, ndi, sei = col("company", "name"), col("industry"), col("series")
    if ii is None:
        raise ConstituentsError("no ISIN column")
    out = []
    for r in rows[k + 1 :]:
        if len(r) <= max(si, ii) or not r[si].strip():
            continue
        isin = r[ii].strip().upper()
        if skip_dummies and r[si].strip().upper().startswith("DUMMY"):
            continue
        if not ISIN_RE.match(isin):
            raise ConstituentsError(f"bad ISIN {isin!r} for {r[si].strip()}")
        out.append(
            {"company": _cell(r, ni), "industry": _cell(r, ndi), "symbol": r[si].strip().upper(), "series": _cell(r, sei), "isin": isin}
        )
    if not out:
        raise ConstituentsError("no rows")
    if len({r["isin"] for r in out}) != len(out):
        raise ConstituentsError("duplicate ISIN")
    return out


def check_size(spec: IndexSpec, n: int) -> None:
    lo, hi = spec.nominal or (5, 200)
    if spec.nominal:
        lo = int(lo * 0.9)
        hi = hi + max(2, hi // 50)
    if not lo <= n <= hi:
        raise ConstituentsError(f"{n} rows, expected {spec.nominal or 'at least 5'}")


@dataclass
class SnapshotResult:
    date: date
    members: pl.DataFrame
    raw: pl.DataFrame
    failed: dict[str, str] = field(default_factory=dict)


def fetch_one(spec: IndexSpec, fetcher: PoliteFetcher, raw_dir: Path) -> tuple[str, bytes, list[dict[str, str]]]:
    errors = []
    for url in spec.urls:
        try:
            body = fetcher.get(url)
            rows = parse_constituents(body)
            check_size(spec, len(rows))
        except (IndicesFetchError, ConstituentsError) as e:
            errors.append(f"{url}: {e}")
            continue
        raw_dir.mkdir(parents=True, exist_ok=True)
        (raw_dir / spec.file).write_bytes(body)
        return url, body, rows
    raise IndicesFetchError("; ".join(errors))


def take_snapshot(
    on: date,
    fetcher: PoliteFetcher,
    raw_root: Path,
    specs: tuple[IndexSpec, ...] = INDICES,
    retry_pause: float = 60.0,
) -> SnapshotResult:
    members, raws, failed = [], [], {}
    raw_dir = raw_root / "constituents" / on.isoformat()
    todo = list(specs)
    for attempt in range(2):
        if attempt:
            todo = [s for s in specs if s.name in failed]
            if not todo:
                break
            fetcher.sleep(retry_pause)
        for spec in todo:
            try:
                url, body, rows = fetch_one(spec, fetcher, raw_dir)
            except IndicesFetchError as e:
                failed[spec.name] = str(e)
                continue
            failed.pop(spec.name, None)
            raws.append({"date": on, "index": spec.name, "url": url, "sha256": hashlib.sha256(body).hexdigest(), "content": body})
            for r in rows:
                members.append({"date": on, "index": spec.name, **r, "isin_key": isin_key(r["isin"])})
    return SnapshotResult(
        on,
        pl.DataFrame(members, schema=SNAPSHOT_SCHEMA),
        pl.DataFrame(raws, schema=RAW_SCHEMA),
        failed,
    )


def snapshot_from_files(on: date, folder: Path, specs: tuple[IndexSpec, ...] = INDICES) -> SnapshotResult:
    """Build a snapshot from constituent files already on disk (no network)."""
    members, raws, failed = [], [], {}
    for spec in specs:
        p = folder / spec.file
        if not p.exists():
            failed[spec.name] = "missing"
            continue
        body = p.read_bytes()
        try:
            rows = parse_constituents(body)
            check_size(spec, len(rows))
        except ConstituentsError as e:
            failed[spec.name] = str(e)
            continue
        raws.append({"date": on, "index": spec.name, "url": f"file:{p.name}", "sha256": hashlib.sha256(body).hexdigest(), "content": body})
        members += [{"date": on, "index": spec.name, **r, "isin_key": isin_key(r["isin"])} for r in rows]
    return SnapshotResult(on, pl.DataFrame(members, schema=SNAPSHOT_SCHEMA), pl.DataFrame(raws, schema=RAW_SCHEMA), failed)


def snapshot_path(out_dir: Path, on: date, kind: str = "snapshots") -> Path:
    return out_dir / "indices" / kind / f"year={on.year}" / f"date={on.isoformat()}.parquet"


def write_snapshot(out_dir: Path, snap: SnapshotResult) -> Path:
    p = snapshot_path(out_dir, snap.date)
    p.parent.mkdir(parents=True, exist_ok=True)
    snap.members.write_parquet(p, compression="zstd")
    r = snapshot_path(out_dir, snap.date, "raw_csv")
    r.parent.mkdir(parents=True, exist_ok=True)
    snap.raw.write_parquet(r, compression="zstd")
    return p


def snapshot_dates(out_dir: Path) -> list[date]:
    root = out_dir / "indices" / "snapshots"
    return sorted(date.fromisoformat(p.stem.split("=", 1)[1]) for p in root.rglob("date=*.parquet"))


def read_snapshot(out_dir: Path, on: date) -> pl.DataFrame:
    return pl.read_parquet(snapshot_path(out_dir, on)).cast(SNAPSHOT_SCHEMA)  # type: ignore[arg-type]


def previous_snapshot(out_dir: Path, before: date, max_files: int = 60) -> pl.DataFrame | None:
    """Latest earlier list of each index, so a day an index failed to fetch is bridged."""
    parts, seen = [], set()
    for d in [d for d in snapshot_dates(out_dir) if d < before][::-1][:max_files]:
        s = read_snapshot(out_dir, d).filter(~pl.col("index").is_in(sorted(seen)))
        if s.height:
            parts.append(s)
            seen |= set(s["index"])
        if seen >= {x.name for x in INDICES}:
            break
    return pl.concat(parts) if parts else None


def diff_snapshots(prev: pl.DataFrame, cur: pl.DataFrame) -> tuple[pl.DataFrame, dict[str, str]]:
    """Membership changes between two snapshots, keyed by ISIN key per index.

    Only indices present in both snapshots are compared. An index whose churn
    exceeds MAX_CHURN is reported as suspect and skipped, never applied.
    """
    rows, suspect = [], {}
    cur_date = cur["date"][0] if cur.height else None
    for idx in sorted(set(prev["index"]) & set(cur["index"])):
        p = prev.filter(pl.col("index") == idx)
        prev_date = p["date"].max()
        a = {r["isin_key"]: r for r in p.iter_rows(named=True)}
        b = {r["isin_key"]: r for r in cur.filter(pl.col("index") == idx).iter_rows(named=True)}
        outs, ins = set(a) - set(b), set(b) - set(a)
        if max(len(outs), len(ins)) > MAX_CHURN * max(len(a), 1):
            suspect[idx] = f"{len(outs)} out, {len(ins)} in of {len(a)}"
            continue
        for k in sorted(outs):
            rows.append({"date": cur_date, "index": idx, "action": "out", "isin": a[k]["isin"], "isin_key": k, "symbol": a[k]["symbol"], "prev_snapshot": prev_date})
        for k in sorted(ins):
            rows.append({"date": cur_date, "index": idx, "action": "in", "isin": b[k]["isin"], "isin_key": k, "symbol": b[k]["symbol"], "prev_snapshot": prev_date})
    return pl.DataFrame(rows, schema=CHANGE_SCHEMA), suspect
