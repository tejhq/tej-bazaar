import json
import shutil
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest
import responses
from typer.testing import CliRunner

from pipeline.cli import app
from pipeline.results import build, fetch, legacy, parse, store
from pipeline.results.commands import legacy_dir

# XBRL and listing records trimmed from NSE legacy filings fetched 2026-12-23.
FX = Path(__file__).parent / "fixtures" / "results"
ARCH = "https://nsearchives.nseindia.in/corporate/xbrl/"
FILES = {
    "INDAS_37522_30151_27072018083745_WEB": "legacy_indas_reliance_consolidated.xml",
    "INDAS_44673_103899_23052019053605_WEB": "legacy_indas_orientbell_q4.xml",
    "INDAS_44696_103993_24052019111657_WEB": "legacy_indas_orientbell_annual.xml",
    "BANKING_66020_392289_18012021123514_WEB": "legacy_bank_hdfcbank_standalone.xml",
    "NBFC_INDAS_80142_592430_18012022071236_WEB": "legacy_nbfc_bajfinance_consolidated.xml",
    "NONINDAS_71320_459292_15062021035445_WEB": "legacy_nonindas_tembo_annual.xml",
}
Q1 = (date(2018, 4, 1), date(2018, 6, 30))
runner = CliRunner()


def _x(name: str) -> bytes:
    return (FX / name).read_bytes()


def _raw(root: Path) -> Path:
    raw = root / "raw" / "results" / "nse_legacy"
    (raw / "range").mkdir(parents=True)
    for p in ("quarterly", "annual"):
        shutil.copy(FX / f"legacy_{p}.json", raw / "range" / f"{p}_20180501_20220131.json")
    for fid, local in FILES.items():
        fetch.write_zst(fetch.archive_path(raw, f"{ARCH}{fid}.xml", datetime(2020, 1, 1)), _x(local))
    return raw


def _hist(*rows) -> pl.DataFrame:
    schema = {"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date}
    return pl.DataFrame(list(rows), schema=schema, orient="row")


def _client(**kw) -> fetch.ResultsClient:
    c = legacy.client(0, None, **kw)
    c.sleep = lambda s: None
    return c


def _assemble(rows: list[dict], hist: pl.DataFrame | None = None) -> pl.DataFrame:
    """Rows of one period each; keys are PARSED_SCHEMA or FILING_SCHEMA columns."""
    base = {
        "symbol": "AAA", "company": "AAA Limited", "nature": "standalone", "format": "indas", "status": "ok",
        "isin_xbrl": "INE000A01011", "period_start": date(2025, 7, 1), "period_end": date(2025, 9, 30),
        "is_reporting_period": True, "broadcast_at": datetime(2025, 11, 1), "is_revision": False,
        "profit_after_tax": 100.0, "total_income": 1000.0,
    }
    full = []
    for r in rows:
        x = {**base, **r}
        x["period_months"] = (x["period_end"].year - x["period_start"].year) * 12 + x["period_end"].month - x["period_start"].month + 1
        full.append(x)
    filings = store.frame(full, store.FILING_SCHEMA).unique("filing_id", keep="first", maintain_order=True)
    return store.assemble(store.frame(full, store.PARSED_SCHEMA), filings, _hist() if hist is None else hist)


# listing


def test_listing_merges_quarterly_and_annual_records_of_one_file(tmp_path):
    by = {r["filing_id"]: r for r in legacy.read_raw(_raw(tmp_path))}
    q4 = by["INDAS_44673_103899_23052019053605_WEB"]
    assert q4["quarter_end"] == date(2019, 3, 31) and q4["nature"] == "standalone"
    assert q4["listed"] == [(date(2018, 4, 1), date(2019, 3, 31)), (date(2019, 1, 1), date(2019, 3, 31))]
    assert q4["listing_source"].startswith("legacy-range:")
    rel = by["INDAS_37522_30151_27072018083745_WEB"]
    assert rel["broadcast_at"] == datetime(2018, 8, 7, 17, 10, 30) and rel["format"] == "indas"
    assert rel["isin_listed"] == "INE002A01018" and rel["listed"] == [Q1]
    assert by["BANKING_66020_392289_18012021123514_WEB"]["format"] == "bank"
    assert by["NBFC_INDAS_80142_592430_18012022071236_WEB"]["format"] == "nbfc"
    assert by["NONINDAS_71320_459292_15062021035445_WEB"]["format"] == "nonindas"
    without = [r for r in by.values() if r["xbrl_url"] is None]
    assert len(without) == 1 and without[0]["filing_id"].startswith("L") and without[0]["symbol"] == "TCS"


def test_revision_is_derived_from_an_earlier_filing_of_the_same_period(tmp_path):
    raw = _raw(tmp_path)
    p = raw / "range" / "quarterly_20180501_20220131.json"
    recs = json.loads(p.read_text())
    again = next(dict(r) for r in recs if r["symbol"] == "RELIANCE")
    again.update(xbrl=f"{ARCH}INDAS_39999_40000_20082018120000_WEB.xml", broadCastDate="20-Aug-2018 12:00:00", seqNumber="1099999")
    p.write_text(json.dumps([again, *recs]))
    by = {r["filing_id"]: r for r in legacy.read_raw(raw)}
    assert by["INDAS_39999_40000_20082018120000_WEB"]["is_revision"] is True
    assert by["INDAS_37522_30151_27072018083745_WEB"]["is_revision"] is False


# parse


def test_undefined_context_uses_the_files_own_dates():
    r = parse.parse(_x("legacy_indas_reliance_consolidated.xml"), [Q1])
    assert b"<xbrli:context" not in _x("legacy_indas_reliance_consolidated.xml")
    (p,) = r.periods
    assert (p.start, p.end, p.months) == (*Q1, 3) and r.reporting is p
    assert p.values["revenue_from_operations"] == 1_330_690_000_000
    assert p.values["profit_after_tax"] == 94_850_000_000
    assert p.values["pat_attributable_to_owners"] == 94_590_000_000
    assert p.values["basic_eps"] == 15.97
    assert r.meta["level_of_rounding"] == "Crores"


def test_q4_file_gives_the_quarter_and_the_full_year():
    listed = [(date(2018, 4, 1), date(2019, 3, 31)), (date(2019, 1, 1), date(2019, 3, 31))]
    r = parse.parse(_x("legacy_indas_orientbell_q4.xml"), listed)
    assert [(p.start, p.months) for p in r.periods] == [(date(2019, 1, 1), 3), (date(2018, 4, 1), 12)]
    assert r.reporting.months == 3
    assert [p.values["revenue_from_operations"] for p in r.periods] == [1_651_700_000, 5_711_400_000]


def test_annual_only_file_drops_the_all_zero_quarter():
    r = parse.parse(_x("legacy_indas_orientbell_annual.xml"), [(date(2018, 4, 1), date(2019, 3, 31))])
    assert [p.months for p in r.periods] == [12] and r.reporting.months == 12
    assert r.reporting.values["profit_after_tax"] == 92_900_000
    assert r.flags == ["blank_period_dropped"]


def test_bank_dates_come_from_the_listing_and_ratio_units_are_tolerated():
    r = parse.parse(_x("legacy_bank_hdfcbank_standalone.xml"), [(date(2020, 10, 1), date(2020, 12, 31))])
    assert [(p.start, p.months) for p in r.periods] == [(date(2020, 10, 1), 3), (date(2020, 4, 1), 9)]
    v = r.reporting.values
    assert parse.detect_format(r) == "bank" and r.flags == []
    assert v["interest_earned"] == 300_797_000_000 and v["profit_after_tax"] == 87_582_900_000
    assert (v["gross_npa_ratio"], v["net_npa_ratio"], v["return_on_assets"]) == (0.0081, 0.0009, 0.0055)
    assert r.periods[1].values["profit_after_tax"] == 229_300_200_000


def test_nbfc_and_placeholder_profit():
    r = parse.parse(_x("legacy_nbfc_bajfinance_consolidated.xml"), [(date(2021, 10, 1), date(2021, 12, 31))])
    assert parse.detect_format(r) == "nbfc"
    assert r.reporting.values["impairment_on_financial_instruments"] == 10_511_700_000
    assert r.periods[1].values["basic_eps"] == 76.51
    t = parse.parse(_x("legacy_nonindas_tembo_annual.xml"), [(date(2020, 4, 1), date(2021, 3, 31))])
    assert t.reporting.values["profit_after_tax"] == 1000
    assert "pat_placeholder" in parse.sanity_flags(t.reporting.values)


def test_legacy_instance_needs_the_listing():
    with pytest.raises(parse.ParseError) as e:
        parse.parse(_x("legacy_indas_reliance_consolidated.xml"))
    assert e.value.reason == "unknown_taxonomy"
    with pytest.raises(parse.ParseError) as e:
        parse.parse(_x("legacy_indas_reliance_consolidated.xml"), [])
    assert e.value.reason == "no_listed_period"


def test_bank_profit_against_segment_total():
    p = parse.Period(*Q1, values={"profit_before_tax": 100.0}, segment_pbt=60.0)
    assert parse.bank_total_flags(p) == ["segment_pbt_mismatch"]
    p.segment_pbt = 90.0
    assert parse.bank_total_flags(p) == []


# fetch: stop on the first block


@pytest.mark.parametrize("status", [403, 429])
@responses.activate
def test_both_eras_stop_at_the_first_block(tmp_path, status):
    responses.add(responses.GET, legacy.API.split("?")[0], status=status)
    responses.add(responses.GET, fetch.API.split("?")[0], status=status)
    responses.add(responses.GET, ARCH + "A.xml", status=status)
    rep = legacy.fetch_range(_client(), date(2018, 5, 1), date(2018, 8, 31), tmp_path, today=date(2026, 1, 1))
    assert rep.aborted and len(rep.blocked) == 1 and len(responses.calls) == 1
    c = fetch.client(0, None)
    c.sleep, c.warmed = (lambda s: None), True
    rep = fetch.fetch_symbols(c, ["A", "B"], tmp_path)
    assert rep.aborted and rep.blocked == ["A"] and len(responses.calls) == 2
    for client in (_client(), c):
        before = len(responses.calls)
        rep = fetch.download(client, [fetch.Wanted(ARCH + n, None, n) for n in ("A.xml", "B.xml")], tmp_path)
        assert rep.aborted and rep.blocked == ["A.xml"] and len(responses.calls) == before + 1


@responses.activate
def test_range_fetch_resumes_and_sends_a_plain_client_name(tmp_path):
    responses.add(responses.GET, legacy.API.split("?")[0], json=[{"symbol": "X"}])
    args = (date(2018, 5, 1), date(2018, 6, 30), tmp_path)
    rep = legacy.fetch_range(_client(), *args, today=date(2026, 1, 1))
    assert len(rep.fetched) == 4
    assert {c.request.params["period"] for c in responses.calls} == {"Quarterly", "Annual"}
    assert responses.calls[0].request.headers["User-Agent"] == "tej-bazaar/1.0"
    rep = legacy.fetch_range(_client(), *args, today=date(2026, 1, 1))
    assert len(rep.cached) == 4 and len(responses.calls) == 4


# build


def test_build_merges_both_eras_without_duplicates(tmp_path):
    raw = _raw(tmp_path)
    new = tmp_path / "raw" / "results" / "nse"
    (new / "range").mkdir(parents=True)
    shutil.copy(FX / "range_202610.json", new / "range" / "20261001_20261031.json")
    url = ARCH + "INTEGRATED_FILING_BANKING_1740912_17102026054806_WEB.xml"
    fetch.write_zst(fetch.archive_path(new, url, datetime(2026, 10, 1)), _x("bank_hdfcbank_standalone.xml"))
    out = tmp_path / "out"
    res = build.run(new, out, _hist(), workers=1, legacy_raw=raw)
    df = res.facts
    assert df.height == 11 and df["isin"].null_count() == 0
    assert df.unique(["isin", "period_end", "period_months", "nature", "filing_id"]).height == df.height
    hb = df.filter(pl.col("symbol") == "HDFCBANK", pl.col("period_months") == 3)
    assert hb["period_end"].to_list() == [date(2020, 12, 31), date(2026, 9, 30)]
    src = dict(res.filings.select("filing_id", "listing_source").iter_rows())
    assert src["BANKING_66020_392289_18012021123514_WEB"].startswith("legacy-range")
    assert not src["202131"].startswith("legacy")
    rel = df.filter(pl.col("symbol") == "RELIANCE").row(0, named=True)
    assert rel["isin_reported"] == "INE002A01018" and "late_broadcast" in rel["flags"]
    again = build.run(new, out, _hist(), workers=1, legacy_raw=raw)
    assert again.parsed == 0 and again.facts.equals(df)
    daily = build.run(new, out, _hist(), workers=1)
    assert daily.facts.equals(df)


def test_filing_listed_by_both_endpoints_is_kept_once():
    twin = "INDAS_1_1_01112025000000_WEB"
    df = _assemble([{"filing_id": "500"}, {"filing_id": twin}])
    assert df["filing_id"].to_list() == ["500"]
    df = _assemble([{"filing_id": "500"}, {"filing_id": twin, "profit_after_tax": 90.0}])
    assert df.height == 2


# identity


def test_mistyped_isin_is_corrected_and_the_filed_one_kept():
    d = (date(2010, 1, 1), date(2026, 12, 1))
    hist = _hist(("INE038A01020", "HINDALCO", *d), ("INE308A01020", "OTHER", *d))
    row = _assemble([{"filing_id": "1", "symbol": "HINDALCO", "isin_xbrl": "INE308A01020"}], hist).row(0, named=True)
    assert row["isin"] == "INE038A01020" and row["isin_reported"] == "INE308A01020"


def test_isin_follows_symbol_history_by_period():
    hist = _hist(("INE000A01011", "AAA", date(2010, 1, 1), date(2025, 7, 31)), ("INE000A01029", "AAA", date(2025, 8, 1), date(2026, 12, 1)))
    df = _assemble(
        [{"filing_id": "1", "period_start": date(2025, 4, 1), "period_end": date(2025, 6, 30), "isin_xbrl": "INE000A01029"}, {"filing_id": "2"}], hist
    )
    assert df["isin"].to_list() == ["INE000A01011", "INE000A01029"]


def test_unknown_symbol_with_bad_isin_borrows_a_sibling_row():
    df = _assemble([{"filing_id": "1"}, {"filing_id": "2", "isin_xbrl": "NA", "nature": "consolidated"}])
    assert df["isin"].to_list() == ["INE000A01011"] * 2
    assert sorted(df["isin_reported"].to_list()) == ["INE000A01011", "NA"]


def test_old_symbol_is_renamed():
    hist = _hist(("INE000A01011", "OLD", date(2015, 1, 1), date(2025, 10, 31)), ("INE000A01011", "NEW", date(2025, 11, 1), date(2026, 12, 1)))
    assert _assemble([{"filing_id": "1", "symbol": "OLD"}], hist)["symbol"].to_list() == ["NEW"]
    df = _assemble([{"filing_id": "1", "symbol": "DEAD"}, {"filing_id": "2", "symbol": "LIVE", "broadcast_at": datetime(2026, 1, 1)}])
    assert set(df["symbol"]) == {"LIVE"}


def test_file_written_before_isin_reported_still_reads(tmp_path):
    df = _assemble([{"filing_id": "1"}])
    p = tmp_path / "old.parquet"
    df.drop("isin_reported").write_parquet(p)
    back = store.read(p, store.SCHEMA)
    assert back.columns == list(store.SCHEMA) and back["isin_reported"].to_list() == ["INE000A01011"]


# one reporting length per period

H1 = {"period_start": date(2025, 4, 1)}
BOTH = [
    {"filing_id": "2", "profit_after_tax": 60.0, "total_income": 550.0},
    {"filing_id": "2", **H1, "is_reporting_period": False},
]


@pytest.mark.parametrize(
    ("half", "flags"),
    [
        ({}, "ytd_only_filing"),
        ({"profit_after_tax": 60.0, "total_income": 550.0}, "period_mislabelled,ytd_only_filing"),
        ({"profit_after_tax": 77.0}, "ytd_differs,ytd_only_filing"),
    ],
)
def test_half_year_only_filing_beside_a_quarter_is_demoted(half, flags):
    df = _assemble([{"filing_id": "1", **H1, **half}, *BOTH])
    row = df.filter(pl.col("filing_id") == "1").row(0, named=True)
    assert row["is_reporting_period"] is False and row["flags"] == flags
    rep = df.filter("is_reporting_period")
    assert rep.height == 1 and rep["period_months"].item() == 3


def test_half_yearly_filer_keeps_its_reporting_row():
    row = _assemble([{"filing_id": "1", **H1}]).row(0, named=True)
    assert row["is_reporting_period"] is True and row["flags"] is None


def test_zero_npa_ratio_is_flagged_not_changed():
    df = _assemble([{"filing_id": "1", "format": "bank", "gross_npa_ratio": 0.0}, {"filing_id": "2", "symbol": "B", "isin_xbrl": "INE000B01011", "format": "bank", "gross_npa_ratio": 0.01}])
    assert dict(df.select("symbol", "flags").iter_rows()) == {"AAA": "npa_ratio_zero", "B": None}
    assert df["gross_npa_ratio"].to_list() == [0.0, 0.01]


# CLI


@responses.activate
def test_cli_legacy_fetch_download_and_build(tmp_path):
    data = tmp_path / "data"
    q, a = json.loads(_x("legacy_quarterly.json")), json.loads(_x("legacy_annual.json"))
    responses.add_callback(
        responses.GET, legacy.API.split("?")[0], callback=lambda r: (200, {}, json.dumps(q if r.params["period"] == "Quarterly" else a))
    )
    base = ["--data-dir", str(data)]
    r = runner.invoke(app, ["results", "fetch-legacy", "--from", "2018-05-01", "--to", "2018-05-31", "--sleep", "0", *base])
    assert r.exit_code == 0, r.output
    raw = legacy_dir(data)
    assert (raw / "run.log").exists()
    r = runner.invoke(app, ["results", "download-legacy", "--dry-run", *base])
    assert r.exit_code == 0 and "6 to fetch" in " ".join(r.output.split())
    for fid, local in FILES.items():
        responses.add(responses.GET, f"{ARCH}{fid}.xml", body=_x(local))
    r = runner.invoke(app, ["results", "download-legacy", "--sleep", "0", "--max-files", "2", *base])
    assert r.exit_code == 0 and len(fetch.archived(raw)) == 2
    r = runner.invoke(app, ["results", "download-legacy", "--sleep", "0", *base])
    assert r.exit_code == 0 and len(fetch.archived(raw)) == 6
    r = runner.invoke(app, ["results", "build", *base])
    assert r.exit_code == 0, r.output
    assert pl.read_parquet(store.out_path(data / "out")).height == 9


@responses.activate
def test_cli_legacy_download_exits_2_on_429(tmp_path):
    raw = _raw(tmp_path)
    shutil.rmtree(raw / "xbrl")
    for fid in FILES:
        responses.add(responses.GET, f"{ARCH}{fid}.xml", status=429)
    r = runner.invoke(app, ["results", "download-legacy", "--sleep", "0", "--data-dir", str(tmp_path)])
    assert r.exit_code == 2 and len(responses.calls) == 1
