from datetime import date
from pathlib import Path

import polars as pl
import pytest
from typer.testing import CliRunner

from pipeline.cli import app
from pipeline.indices import commands
from pipeline.indices.catalog import BY_NAME, IndexSpec
from pipeline.indices.fetch import IndicesFetchError, PoliteFetcher
from pipeline.indices.membership import apply_changes, as_of, refine, seed
from pipeline.indices.snapshot import (
    ConstituentsError,
    diff_snapshots,
    isin_key,
    parse_constituents,
    previous_snapshot,
    take_snapshot,
    write_snapshot,
)

HEAD = "Company Name,Industry,Symbol,Series,ISIN Code\n"


def csv_of(rows):
    return (HEAD + "".join(f"{s} Ltd.,X,{s},EQ,{i}\n" for s, i in rows)).encode()


def isin(n):
    return f"INE{n:04d}A1011"


def members(n, start=0):
    return [(f"S{k}", isin(k)) for k in range(start, start + n)]


class FakeResp:
    def __init__(self, code, body=b""):
        self.status_code, self.content = code, body


class FakeSession:
    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def get(self, url, headers=None, timeout=None):
        self.calls.append(url)
        r = self.routes.get(url, FakeResp(404))
        if isinstance(r, list):
            return r.pop(0)
        return r


def fetcher(routes, **kw):
    sleeps = []
    f = PoliteFetcher(session=FakeSession(routes), sleep=sleeps.append, clock=lambda: 0.0, **kw)
    return f, sleeps


def test_isin_key():
    assert isin_key("INE721A01013") == "INE721A01"
    assert isin_key("bad") is None


def test_parse_constituents_rejects_html_and_bad_isin():
    assert parse_constituents(csv_of([("A", isin(1))]))[0] == {
        "company": "A Ltd.", "industry": "X", "symbol": "A", "series": "EQ", "isin": isin(1)}
    with pytest.raises(ConstituentsError):
        parse_constituents(b"<html><body>blocked</body></html>")
    with pytest.raises(ConstituentsError):
        parse_constituents(HEAD.encode() + b"A Ltd.,X,A,EQ,NOTANISIN\n")


def test_fetcher_throttles_and_retries():
    url = "https://x/a.csv"
    f, sleeps = fetcher({url: [FakeResp(429), FakeResp(200, b"ok")]}, backoff=5.0)
    assert f.get(url) == b"ok"
    assert 5.0 in sleeps
    assert f.session.calls == [url, url]
    assert f.get("https://x/missing", allow_404=True) is None
    with pytest.raises(IndicesFetchError):
        f.get("https://x/missing")


def test_fetcher_wayback_uses_long_backoff():
    url = "https://web.archive.org/web/2020id_/x"
    f, sleeps = fetcher({url: [FakeResp(503), FakeResp(200, b"ok")]})
    assert f.get(url) == b"ok"
    assert 300.0 in sleeps


def test_take_snapshot_falls_back_and_reports_failures(tmp_path: Path):
    good = IndexSpec("NIFTY 50", "ind_nifty50list.csv", ("nifty 50",), (50, 51))
    bad = IndexSpec("NIFTY BANK", "ind_niftybanklist.csv", ("nifty bank",), (10, 14))
    routes = {
        good.urls[0]: FakeResp(200, b"<html>nope</html>"),
        good.urls[1]: FakeResp(200, csv_of(members(50))),
        bad.urls[0]: FakeResp(200, csv_of(members(3))),
        bad.urls[1]: FakeResp(503),
    }
    f, sleeps = fetcher(routes, retries=1)
    snap = take_snapshot(date(2026, 12, 14), f, tmp_path, (good, bad), retry_pause=60.0)
    assert snap.members.filter(pl.col("index") == "NIFTY 50").height == 50
    assert set(snap.failed) == {"NIFTY BANK"}
    assert 60.0 in sleeps
    assert (tmp_path / "constituents" / "2026-12-14" / "ind_nifty50list.csv").exists()
    assert snap.raw["url"].to_list() == [good.urls[1]]


def _snap(d, rows, index="NIFTY 50"):
    return pl.DataFrame(
        [{"date": d, "index": index, "company": "", "industry": "", "symbol": s, "series": "EQ", "isin": i, "isin_key": isin_key(i)} for s, i in rows]
    )


def test_diff_and_churn_guard():
    a = _snap(date(2026, 1, 1), members(50))
    b = _snap(date(2026, 1, 2), members(49) + [("NEW", isin(900))])
    ch, suspect = diff_snapshots(a, b)
    assert ch.select("action", "symbol").rows() == [("out", "S49"), ("in", "NEW")]
    assert not suspect
    ch, suspect = diff_snapshots(a, _snap(date(2026, 1, 2), members(50, 100)))
    assert ch.height == 0 and "NIFTY 50" in suspect


def test_previous_snapshot_bridges_a_failed_index(tmp_path: Path):
    from pipeline.indices.snapshot import SnapshotResult

    d1, d2 = date(2026, 1, 1), date(2026, 1, 2)
    write_snapshot(tmp_path, SnapshotResult(d1, pl.concat([_snap(d1, members(50)), _snap(d1, members(12), "NIFTY BANK")]), pl.DataFrame(), {}))
    write_snapshot(tmp_path, SnapshotResult(d2, _snap(d2, members(50)), pl.DataFrame(), {}))
    prev = previous_snapshot(tmp_path, date(2026, 1, 3))
    assert prev.group_by("index").agg(pl.col("date").max()).sort("index").rows() == [("NIFTY 50", d2), ("NIFTY BANK", d1)]


def test_refine_and_apply_changes():
    d0, d1 = date(2026, 3, 27), date(2026, 3, 30)
    s0 = _snap(d0, members(3))
    s1 = _snap(d1, [("S0", isin(0)), ("S1R", isin(1)), ("NEW", isin(9))])
    m = seed(s0)
    ch, _ = diff_snapshots(s0, s1)
    events = pl.DataFrame(
        [{"effective": date(2026, 3, 30), "index": "NIFTY 50", "action": "in", "isin": isin(9), "isin_key": isin_key(isin(9)), "symbol": "NEW", "name": "", "source": "release:ind_prs1.pdf"}]
    )
    ch = refine(ch, events)
    assert ch.filter(pl.col("action") == "in")["source"].to_list() == ["release:ind_prs1.pdf"]
    assert ch.filter(pl.col("action") == "out")["source"].to_list() == ["snapshot:2026-03-30"]
    m = apply_changes(m, ch, s1)
    now = as_of(m, "NIFTY 50", d1)
    assert sorted(now["symbol"]) == ["NEW", "S0", "S1R"]
    old = as_of(m, "NIFTY 50", d0)
    assert sorted(old["symbol"]) == ["S0", "S1", "S2"]
    assert m.filter(pl.col("symbol") == "S2")["valid_to"].to_list() == [date(2026, 3, 29)]


def test_cli_snapshot_writes_and_flags_failure(tmp_path: Path, monkeypatch):
    specs = (BY_NAME["NIFTY 50"], BY_NAME["NIFTY BANK"])
    monkeypatch.setattr("pipeline.indices.snapshot.INDICES", specs)
    monkeypatch.setattr(commands, "INDICES", specs)
    pages = {BY_NAME["NIFTY 50"].urls[0]: csv_of(members(50)), BY_NAME["NIFTY BANK"].urls[0]: csv_of(members(12, 200))}

    def fake_get(self, url, allow_404=False):
        if url in pages:
            return pages[url]
        raise IndicesFetchError("down")

    monkeypatch.setattr(PoliteFetcher, "get", fake_get)
    monkeypatch.setattr(commands, "PoliteFetcher", lambda **kw: PoliteFetcher(sleep=lambda s: None, **kw))
    out, raw = tmp_path / "out", tmp_path / "raw"
    r = CliRunner().invoke(app, ["indices-snapshot", "--data-dir", str(out), "--raw-dir", str(raw), "--date", "2026-12-14"])
    assert r.exit_code == 0, r.output
    m = pl.read_parquet(out / "indices" / "membership.parquet")
    assert m.height == 62 and m["source"].unique().to_list() == ["snapshot:2026-12-14"]
    pages[BY_NAME["NIFTY 50"].urls[0]] = csv_of(members(49) + [("NEW", isin(900))])
    del pages[BY_NAME["NIFTY BANK"].urls[0]]
    r = CliRunner().invoke(app, ["indices-snapshot", "--data-dir", str(out), "--raw-dir", str(raw), "--date", "2026-12-15"])
    assert r.exit_code == 2, r.output
    m = pl.read_parquet(out / "indices" / "membership.parquet")
    assert as_of(m, "NIFTY 50", date(2026, 12, 15)).height == 50
    assert as_of(m, "NIFTY BANK", date(2026, 12, 15)).height == 12
    ch = pl.read_parquet(out / "indices" / "changes.parquet")
    assert sorted(ch["symbol"]) == ["NEW", "S49"]
    assert (out / "indices" / "raw_csv" / "year=2026" / "date=2026-12-15.parquet").exists()
