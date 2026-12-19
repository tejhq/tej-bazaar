import json
import shutil
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest
import responses
from typer.testing import CliRunner

from pipeline.cli import app
from pipeline.shareholding import fetch, parse, store
from pipeline.shareholding.commands import raw_dir, universe_symbols

# Trimmed from NSE listing responses captured on 2026-12-19
# (research/fundamentals-feasibility and research/shareholding).
FX = Path(__file__).parent / "fixtures" / "shareholding"
runner = CliRunner()


def _raw(tmp_path: Path) -> Path:
    raw = tmp_path / "raw"
    (raw / "symbol").mkdir(parents=True)
    (raw / "range").mkdir(parents=True)
    shutil.copy(FX / "symbol_RELIANCE.json", raw / "symbol" / "RELIANCE.json")
    shutil.copy(FX / "symbol_BSE.json", raw / "symbol" / "BSE.json")
    shutil.copy(FX / "range_202612.json", raw / "range" / "20261201_20261219.json")
    return raw


def _hist() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "isin": ["INE002A01018"],
            "symbol": ["RELIANCE"],
            "valid_from": [date(2010, 1, 1)],
            "valid_to": [date(2026, 12, 18)],
        }
    )


def _client(**kw) -> fetch.ShpClient:
    return fetch.ShpClient(sleep=lambda s: None, **kw)


def test_parse_symbol_listing(tmp_path):
    rows = parse.parse_symbol_file(_raw(tmp_path) / "symbol" / "RELIANCE.json")
    assert len(rows) == 4
    r = rows[0]
    assert r["symbol"] == "RELIANCE"
    assert r["isin"] is None and r["isin_reported"] is None
    assert r["company"] == "Reliance Industries Limited"
    assert r["period_end"] == date(2026, 9, 30)
    assert r["is_quarter_end"] is True
    assert r["broadcast_at"] == datetime(2026, 10, 21, 16, 25, 15)
    assert r["submitted_on"] == date(2026, 10, 21)
    assert r["promoter_pct"] == 50.44
    assert r["public_pct"] == 49.56
    assert r["dr_pct"] is None
    assert r["employee_trust_pct"] == 0.0
    assert r["is_revised"] is False
    assert r["record_id"] == "216074"
    assert r["xbrl_url"].endswith("SHP_1742991_21102026042504_WEB.xml")
    assert r["source"] == "https://www.nseindia.com/api/corporate-share-holdings-master?index=equities&symbol=RELIANCE"
    old = rows[-1]
    assert old["period_end"] == date(2015, 12, 31)
    assert old["xbrl_url"] is None
    assert old["dr_pct"] == 0.0


def test_parse_range_listing_revision_and_off_quarter(tmp_path):
    rows = parse.parse_range_file(_raw(tmp_path) / "range" / "20261201_20261219.json")
    t = next(r for r in rows if r["symbol"] == "TIERAMET")
    assert t["isin_reported"] == "INE2S5801018"
    assert t["period_end"] == date(2026, 12, 10)
    assert t["is_quarter_end"] is False
    assert t["is_revised"] is True
    assert t["revised_on"] == date(2026, 12, 16)
    assert "typographical" in t["revision_remark"]
    assert t["source"].endswith("from_date=01-12-2026&to_date=19-12-2026")


@pytest.mark.parametrize(
    ("v", "want"),
    [("50.44", 50.44), ("0", 0.0), ("-", None), ("", None), (None, None), ("NA", None), ("1,234.5", 1234.5), ("x", None)],
)
def test_num(v, want):
    assert parse._num(v) == want


def test_symbol_path_round_trip(tmp_path):
    p = fetch.symbol_path(tmp_path, "M&M")
    assert p.name == "M%26M.json"
    assert fetch.symbol_of(p) == "M&M"


def test_dedupe_keeps_latest_broadcast_and_reported_isin(tmp_path):
    base = parse.parse_symbol_file(_raw(tmp_path) / "symbol" / "RELIANCE.json")[0]
    orig = {**base, "record_id": "1", "promoter_pct": 50.0, "broadcast_at": datetime(2026, 10, 21, 9)}
    rev = {**base, "record_id": "2", "promoter_pct": 50.44, "is_revised": True, "broadcast_at": datetime(2026, 11, 2, 9)}
    dup = {**rev, "isin_reported": "INE002A01018"}
    out = store.dedupe(store.frame([rev, orig, dup, rev]))
    assert out.height == 1
    r = out.row(0, named=True)
    assert r["record_id"] == "2"
    assert r["promoter_pct"] == 50.44
    assert r["isin_reported"] == "INE002A01018"


def test_finish_prefers_history_over_reported_isin(tmp_path):
    rows = parse.parse_symbol_file(_raw(tmp_path) / "symbol" / "RELIANCE.json")
    rows = [{**r, "isin_reported": "IN9002A01016"} for r in rows]
    rows.append({**rows[0], "symbol": "OTHER", "record_id": "9", "isin_reported": "IN9111A01011"})
    out = store.finish(store.frame(rows), _hist())
    assert out.filter(pl.col("symbol") == "RELIANCE")["isin"].unique().to_list() == ["INE002A01018"]
    assert out.filter(pl.col("symbol") == "OTHER")["isin"].to_list() == [None]


def test_finish_attaches_isin_and_sorts(tmp_path):
    df = store.frame(parse.parse_raw(_raw(tmp_path)))
    out = store.finish(df, _hist())
    assert out.schema == pl.Schema(store.SCHEMA)
    assert out.height == 10
    assert out["isin"].null_count() == 0
    assert out.filter(pl.col("symbol") == "RELIANCE")["isin"].unique().to_list() == ["INE002A01018"]
    assert out.select("symbol", "period_end").rows() == sorted(out.select("symbol", "period_end").rows())


def test_merge_upserts(tmp_path):
    path = store.out_path(tmp_path / "out")
    rows = parse.parse_symbol_file(_raw(tmp_path) / "symbol" / "RELIANCE.json")
    before, merged = store.merge(path, store.frame(rows[1:]), _hist())
    assert (before, merged.height) == (0, 3)
    store.write(merged, path)
    before, merged = store.merge(path, store.frame(rows[:2]), _hist())
    assert (before, merged.height) == (3, 4)


def test_quality_flags_sum_and_gaps(tmp_path):
    df = store.finish(store.frame(parse.parse_raw(_raw(tmp_path))), _hist())
    q = store.quality(df)
    assert q["rows"] == 10
    assert q["off_quarter"] == 2
    assert q["revised"] == 2
    assert q["sum_off"] == 2
    assert q["missing_quarters"] == 40 + 4


@responses.activate
def test_fetch_symbols_caches_and_resumes(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=403)
    body = (FX / "symbol_RELIANCE.json").read_bytes()
    responses.add(responses.GET, fetch.SYMBOL_URL.format(sym="RELIANCE"), body=body)
    responses.add(responses.GET, fetch.SYMBOL_URL.format(sym="NEWCO"), json=[])
    c = _client(log_path=tmp_path / "requests.log")
    rep = fetch.fetch_symbols(c, ["RELIANCE", "NEWCO"], tmp_path)
    assert rep.fetched == ["RELIANCE"] and rep.empty == ["NEWCO"] and not rep.failed
    assert fetch.symbol_path(tmp_path, "RELIANCE").read_bytes() == body
    assert c.requests == 3
    log = (tmp_path / "requests.log").read_text().splitlines()
    assert log[0].split("\t")[1:3] == ["403", str(len(responses.calls[0].response.content))]
    rep = fetch.fetch_symbols(c, ["RELIANCE", "NEWCO"], tmp_path)
    assert rep.cached == ["RELIANCE", "NEWCO"] and c.requests == 3
    rep = fetch.fetch_symbols(c, ["RELIANCE"], tmp_path, refresh=True)
    assert rep.fetched == ["RELIANCE"] and c.requests == 4


@responses.activate
def test_fetch_retries_403_then_succeeds(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=200)
    url = fetch.SYMBOL_URL.format(sym="ITC")
    responses.add(responses.GET, url, status=403)
    responses.add(responses.GET, url, status=429)
    responses.add(responses.GET, url, json=[])
    waits = []
    c = fetch.ShpClient(sleep=waits.append, min_gap=0, backoff=10, block_backoff=60)
    rep = fetch.fetch_symbols(c, ["ITC"], tmp_path)
    assert rep.empty == ["ITC"]
    assert [w for w in waits if w >= 10] == [60, 20]


@responses.activate
def test_fetch_stops_after_consecutive_blocks(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=403)
    for s in ("A", "B", "C"):
        responses.add(responses.GET, fetch.SYMBOL_URL.format(sym=s), status=403)
    c = _client(retries=2)
    rep = fetch.fetch_symbols(c, ["A", "B", "C"], tmp_path, max_blocked=2)
    assert rep.aborted and rep.blocked == ["A", "B"]
    assert not fetch.symbol_path(tmp_path, "A").exists()
    assert c.requests == 1 + 2 * 2


@responses.activate
def test_fetch_rejects_html_and_does_not_cache(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=200)
    responses.add(responses.GET, fetch.SYMBOL_URL.format(sym="X"), body="<html>Access Denied</html>")
    responses.add(responses.GET, fetch.SYMBOL_URL.format(sym="Y"), json={"error": "x"})
    rep = fetch.fetch_symbols(_client(), ["X", "Y"], tmp_path)
    assert set(rep.failed) == {"X", "Y"} and not rep.aborted
    assert not fetch.symbol_path(tmp_path, "X").exists()


def test_windows_split_by_month():
    assert fetch.windows(date(2026, 11, 19), date(2026, 12, 19)) == [
        (date(2026, 11, 19), date(2026, 11, 30)),
        (date(2026, 12, 1), date(2026, 12, 19)),
    ]
    assert fetch.windows(date(2025, 12, 5), date(2026, 1, 2))[0] == (date(2025, 12, 5), date(2025, 12, 31))


@responses.activate
def test_fetch_range_reuses_settled_months_only(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=403)
    nov = fetch.RANGE_URL.format(f="19-11-2026", t="30-11-2026")
    dec = fetch.RANGE_URL.format(f="01-12-2026", t="19-12-2026")
    responses.add(responses.GET, nov, json=[])
    responses.add(responses.GET, dec, body=(FX / "range_202612.json").read_bytes())
    c = _client()
    today = date(2026, 12, 19)
    rep = fetch.fetch_range(c, date(2026, 11, 19), today, tmp_path, today=today)
    assert rep.fetched == ["2026-12-01..2026-12-19"] and rep.empty == ["2026-11-19..2026-11-30"]
    rep = fetch.fetch_range(c, date(2026, 11, 19), today, tmp_path, today=today)
    assert rep.cached == ["2026-11-19..2026-11-30"] and rep.fetched == ["2026-12-01..2026-12-19"]
    assert len(parse.parse_range_file(fetch.range_path(tmp_path, date(2026, 12, 1), today))) == 3


def test_universe_symbols(tmp_path):
    p = tmp_path / "EQUITY_L.csv"
    p.write_text("SYMBOL,NAME OF COMPANY, SERIES\nTCS,Tata,EQ\nM&M,Mahindra,EQ\n,blank,EQ\n")
    assert universe_symbols(p) == ["M&M", "TCS"]


def test_cli_fetch_needs_one_mode(tmp_path):
    r = runner.invoke(app, ["shareholding", "fetch", "--data-dir", str(tmp_path)])
    assert r.exit_code != 0
    r = runner.invoke(app, ["shareholding", "fetch", "-s", "TCS", "--days", "3", "--data-dir", str(tmp_path)])
    assert r.exit_code != 0


def test_cli_build_offline(tmp_path):
    data = tmp_path / "fund"
    raw = raw_dir(data)
    raw.parent.mkdir(parents=True)
    shutil.copytree(_raw(tmp_path), raw)
    sh = tmp_path / "nse.parquet"
    _hist().write_parquet(sh)
    r = runner.invoke(app, ["shareholding", "build", "--data-dir", str(data), "--symbol-history", str(sh)])
    assert r.exit_code == 0, r.output
    df = pl.read_parquet(store.out_path(data / "out"))
    assert df.height == 10 and df["isin"].null_count() == 0
    r = runner.invoke(app, ["shareholding", "build", "--data-dir", str(data), "--symbol-history", str(sh)])
    assert r.exit_code == 0 and pl.read_parquet(store.out_path(data / "out")).height == 10


def test_fixture_is_valid_json():
    for p in FX.glob("*.json"):
        assert isinstance(json.loads(p.read_bytes()), list)


@responses.activate
def test_cli_fetch_shard(tmp_path):
    responses.add(responses.GET, fetch.HOME, status=403)
    responses.add(responses.GET, fetch.SYMBOL_URL.format(sym="B"), json=[])
    r = runner.invoke(app, ["shareholding", "fetch", "-s", "A,B,C", "--shard", "1/2", "--sleep", "0", "--data-dir", str(tmp_path)])
    assert r.exit_code == 0, r.output
    assert [c.request.url.rsplit("=", 1)[-1] for c in responses.calls[1:]] == ["B"]
    r = runner.invoke(app, ["shareholding", "fetch", "-s", "A", "--shard", "2/2", "--data-dir", str(tmp_path)])
    assert r.exit_code != 0


def test_cli_build_keeps_history_when_raw_has_only_new(tmp_path):
    data = tmp_path / "fund"
    raw = raw_dir(data)
    raw.parent.mkdir(parents=True)
    src = _raw(tmp_path)
    shutil.copytree(src, raw)
    sh = tmp_path / "nse.parquet"
    _hist().write_parquet(sh)
    assert runner.invoke(app, ["shareholding", "build", "--data-dir", str(data), "--symbol-history", str(sh)]).exit_code == 0
    full = pl.read_parquet(store.out_path(data / "out"))
    shutil.rmtree(raw)
    (raw / "symbol").mkdir(parents=True)
    shutil.copy(src / "symbol" / "RELIANCE.json", raw / "symbol" / "RELIANCE.json")
    r = runner.invoke(app, ["shareholding", "build", "--data-dir", str(data), "--symbol-history", str(sh)])
    assert r.exit_code == 0, r.output
    assert pl.read_parquet(store.out_path(data / "out")).equals(full)


def test_cli_universe_blocked_exits_2(tmp_path, monkeypatch):
    from pipeline.events import sources
    from pipeline.events.client import NseBlockedError

    def blocked(*a, **k):
        raise NseBlockedError("403")

    monkeypatch.setattr(sources, "refresh_equity_lists", blocked)
    r = runner.invoke(app, ["shareholding", "fetch", "--universe", "--sleep", "0", "--data-dir", str(tmp_path)])
    assert r.exit_code == 2, r.output
