import json
import shutil
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest
import responses
from typer.testing import CliRunner

from pipeline.cli import app
from pipeline.results import build, fetch, listing, parse, store
from pipeline.results.commands import raw_dir, wanted

# XBRL trimmed from NSE Integrated Filing instances fetched 2026-12-23 (TCS, HDFCBANK,
# BAJFINANCE, SPECTSTM); the `_rev` file and filing 299999 are a synthetic revision.
FX = Path(__file__).parent / "fixtures" / "results"
ARCH = "https://nsearchives.nseindia.in/corporate/xbrl/"
FILES = {
    "INTEGRATED_FILING_INDAS_1734607_08102026100810_WEB.xml": "indas_tcs_consolidated.xml",
    "INTEGRATED_FILING_BANKING_1740912_17102026054806_WEB.xml": "bank_hdfcbank_standalone.xml",
    "INTEGRATED_FILING_NBFC_INDAS_1742040_19102026075918_WEB.xml": "nbfc_bajfinance_consolidated.xml",
    "INTEGRATED_FILING_NONINDAS_1754568_06112026022005_WEB.xml": "nonindas_spectstm_standalone.xml",
    "INTEGRATED_FILING_INDAS_1799999_12102026060000_WEB.xml": "indas_tcs_consolidated_rev.xml",
}
runner = CliRunner()


def _x(name: str) -> bytes:
    return (FX / name).read_bytes()


def _raw(tmp_path: Path, *, archive: bool = True) -> Path:
    raw = tmp_path / "raw" / "results" / "nse"
    (raw / "range").mkdir(parents=True)
    shutil.copy(FX / "range_202610.json", raw / "range" / "20261001_20261031.json")
    if archive:
        for remote, local in FILES.items():
            fetch.write_zst(fetch.archive_path(raw, ARCH + remote, datetime(2026, 10, 8)), _x(local))
    return raw


def _empty_hist() -> pl.DataFrame:
    return pl.DataFrame(schema={"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date})


def _instance(facts: str, *, ns: str = "http://www.sebi.gov.in/xbrl/2026-01-31/in-capmkt") -> bytes:
    return f"""<?xml version="1.0"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance" xmlns:iso4217="http://www.xbrl.org/2003/iso4217" xmlns:c="{ns}">
<xbrli:context id="OneD"><xbrli:entity><xbrli:identifier scheme="x">1</xbrli:identifier></xbrli:entity>
<xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period></xbrli:context>
<xbrli:unit id="INR"><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unit>
<xbrli:unit id="INRPerShare"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:INR</xbrli:measure></xbrli:unitNumerator>
<xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide></xbrli:unit>
<c:ISIN contextRef="OneD">INE000A01011</c:ISIN>
<c:NatureOfReportStandaloneConsolidated contextRef="OneD">Standalone</c:NatureOfReportStandaloneConsolidated>
<c:LevelOfRounding contextRef="OneD">Lakhs</c:LevelOfRounding>
<c:DateOfStartOfReportingPeriod contextRef="OneD">2026-07-01</c:DateOfStartOfReportingPeriod>
<c:DateOfEndOfReportingPeriod contextRef="OneD">2026-09-30</c:DateOfEndOfReportingPeriod>
{facts}
</xbrli:xbrl>""".encode()


# listing


def test_listing_rows_and_revision_timestamp():
    rows = listing.read_file(FX / "range_202610.json")
    by = {r["filing_id"]: r for r in rows}
    tcs = by["200121"]
    assert tcs["symbol"] == "TCS" and tcs["nature"] == "consolidated" and tcs["format"] == "indas"
    assert tcs["quarter_end"] == date(2026, 9, 30)
    assert tcs["broadcast_at"] == datetime(2026, 10, 8, 22, 7, 33) and tcs["broadcast_src"] == "broadcast"
    assert tcs["is_revision"] is False and tcs["audited"] is True
    rev = by["299999"]
    assert rev["is_revision"] is True and rev["type_sub"] == "Revision"
    assert rev["broadcast_at"] == datetime(2026, 10, 12, 18, 0) and rev["broadcast_src"] == "created"
    assert rev["revised_at"] == datetime(2026, 10, 12, 17, 59, 30)
    assert by["202131"]["format"] == "bank" and by["202131"]["audited"] is False
    assert by["202442"]["format"] == "nbfc"
    assert by["211073"]["format"] == "nonindas"
    assert by["210548"]["format"] == "insurer"


def test_format_of_and_insurer_markers():
    assert listing.format_of(ARCH + "IF_INS_COM_IND_AS_21009_WebXMLFile_20261105_192422730.xml") == "insurer"
    assert listing.format_of(ARCH + "INTEGRATED_FILING_LI_1753953_05112026064508_WEB.xml") == "insurer"
    assert listing.format_of(ARCH + "INTEGRATED_FILING_NBFC_INDAS_1_1_WEB.xml") == "nbfc"
    assert listing.format_of(None) is None


# parse


def test_parse_indas_quarter_and_ytd_in_rupees():
    r = parse.parse(_x("indas_tcs_consolidated.xml"))
    assert r.meta["isin"] == "INE467B01029" and r.meta["level_of_rounding"] == "Crores"
    q, ytd = r.periods
    assert r.reporting is q
    assert (q.start, q.end, q.months, ytd.start, ytd.months) == (date(2026, 7, 1), date(2026, 9, 30), 3, date(2026, 4, 1), 6)
    assert q.values["revenue_from_operations"] == 731_880_000_000
    assert q.values["profit_after_tax"] == 139_340_000_000
    assert q.values["pat_attributable_to_owners"] == 138_840_000_000
    assert q.values["basic_eps"] == 38.37 and q.values["face_value"] == 1
    assert ytd.values["basic_eps"] == 75.27
    assert q.decimals["revenue_from_operations"] == "-7"
    assert parse.detect_format(r) == "indas"
    assert parse.sanity_flags(q.values) == []


def test_parse_bank_fields_and_standalone_drops_owner_pat():
    r = parse.parse(_x("bank_hdfcbank_standalone.xml"))
    v = r.reporting.values
    assert parse.detect_format(r) == "bank"
    assert "revenue_from_operations" not in v
    assert v["interest_earned"] == 834_266_000_000
    assert v["interest_expended"] == 488_074_200_000
    assert v["provisions"] == 35_736_200_000
    assert v["total_expenses"] == 677_742_000_000
    assert v["profit_before_tax"] == 259_098_000_000
    assert v["profit_after_tax"] == 195_099_600_000
    assert v["basic_eps"] == 12.66 and v["diluted_eps"] == 12.63
    assert v["gross_npa_ratio"] == 0.0111 and v["cet1_ratio"] == 0.1887
    assert "pat_attributable_to_owners" not in v


def test_parse_nbfc_and_half_yearly_filer():
    r = parse.parse(_x("nbfc_bajfinance_consolidated.xml"))
    assert parse.detect_format(r) == "nbfc"
    assert r.reporting.values["impairment_on_financial_instruments"] == 21_660_900_000
    assert r.reporting.values["pat_attributable_to_owners"] == 62_662_000_000
    h = parse.parse(_x("nonindas_spectstm_standalone.xml"))
    assert len(h.periods) == 1 and h.reporting.months == 6 and h.reporting.start == date(2026, 4, 1)
    assert h.meta["level_of_rounding"] == "Millions"
    assert h.reporting.values["revenue_from_operations"] == 5_234_930_000


def test_decimals_do_not_rescale_and_unit_mismatch_is_dropped():
    body = _instance(
        '<c:RevenueFromOperations contextRef="OneD" unitRef="INR" decimals="-5">12300000</c:RevenueFromOperations>'
        '<c:ProfitLossForPeriod contextRef="OneD" unitRef="INR" decimals="2">1500000.25</c:ProfitLossForPeriod>'
        '<c:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="OneD" unitRef="INR" decimals="2">1.5</c:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations>'
        '<c:DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="OneD" unitRef="INRPerShare" decimals="INF">1.4</c:DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations>'
    )
    r = parse.parse(body)
    v = r.reporting.values
    assert v["revenue_from_operations"] == 12_300_000
    assert v["profit_after_tax"] == 1_500_000.25
    assert "basic_eps" not in v and v["diluted_eps"] == 1.4
    assert "unit_mismatch:basic_eps" in r.flags


def test_priority_and_conflict():
    body = _instance(
        '<c:BasicEarningsLossPerShareFromContinuingOperations contextRef="OneD" unitRef="INRPerShare" decimals="2">9</c:BasicEarningsLossPerShareFromContinuingOperations>'
        '<c:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations contextRef="OneD" unitRef="INRPerShare" decimals="2">2</c:BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations>'
        '<c:ProfitLossForPeriod contextRef="OneD" unitRef="INR" decimals="0">10</c:ProfitLossForPeriod>'
        '<c:ProfitLossForPeriod contextRef="OneD" unitRef="INR" decimals="0">11</c:ProfitLossForPeriod>'
    )
    r = parse.parse(body)
    assert r.reporting.values["basic_eps"] == 2
    assert r.reporting.values["profit_after_tax"] == 10
    assert "conflict:profit_after_tax" in r.flags


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (b"<not xml", "bad_xml"),
        (b"<html><body/></html>", "not_xbrl"),
        (None, "unknown_taxonomy"),
        (_instance("").replace(b"<c:DateOfStartOfReportingPeriod", b"<c:Ignored").replace(b"</c:DateOfStartOfReportingPeriod>", b"</c:Ignored>").replace(b"<c:DateOfEndOfReportingPeriod", b"<c:Ignored2").replace(b"</c:DateOfEndOfReportingPeriod>", b"</c:Ignored2>").replace(b'<c:ISIN contextRef="OneD">INE000A01011</c:ISIN>', b"").replace(b'<c:NatureOfReportStandaloneConsolidated contextRef="OneD">Standalone</c:NatureOfReportStandaloneConsolidated>', b"").replace(b'<c:LevelOfRounding contextRef="OneD">Lakhs</c:LevelOfRounding>', b""), "no_reporting_period"),
        (_instance(""), "no_pl_facts"),
    ],
)
def test_parse_errors(body, reason):
    if body is None:
        body = _instance('<c:ProfitLossForPeriod contextRef="OneD" unitRef="INR">1</c:ProfitLossForPeriod>', ns="http://www.bseindia.com/xbrl/fin/2018-03-31/in-bse-fin")
    with pytest.raises(parse.ParseError) as e:
        parse.parse(body)
    assert e.value.reason == reason


def test_sanity_flags_catch_scale_and_ratio_errors():
    ok = {"profit_after_tax": 1e9, "paid_up_equity_capital": 1e9, "face_value": 10.0, "basic_eps": 10.0}
    assert parse.sanity_flags(ok) == []
    assert parse.sanity_flags({**ok, "profit_after_tax": 1e9 / 1e7}) == ["scale_suspect"]
    assert parse.sanity_flags({**ok, "basic_eps": 3.0}) == ["eps_mismatch"]
    assert parse.sanity_flags({**ok, "basic_eps": -10.0}) == ["eps_sign"]
    assert parse.sanity_flags({**ok, "gross_npa_ratio": 1.11}) == ["ratio_as_percent:gross_npa_ratio"]
    assert parse.sanity_flags({**ok, "pat_attributable_to_owners": 0.0}) == ["owners_pat_zero"]


# archive and fetch


def test_zst_roundtrip_and_archive_layout(tmp_path):
    p = fetch.archive_path(tmp_path, ARCH + "A_1_WEB.xml", datetime(2026, 5, 3))
    assert p == tmp_path / "xbrl" / "2026-05" / "A_1_WEB.xml.zst"
    fetch.write_zst(p, b"<xbrl/>" * 1000)
    assert fetch.read_zst(p) == b"<xbrl/>" * 1000
    assert p.stat().st_size < 1000
    assert fetch.archived(tmp_path) == {"A_1_WEB.xml": p}


def _client(**kw):
    c = fetch.client(0, None, **kw)
    c.sleep = lambda s: None
    c.warmed = True
    return c


@responses.activate
def test_fetch_range_paginates(tmp_path):
    base = fetch.RANGE_URL.split("?")[0]
    pages = {1: [{"seq_Id": "1"}, {"seq_Id": "2"}], 2: [{"seq_Id": "3"}]}

    def cb(req):
        page = int(req.params["page"])
        return 200, {}, json.dumps({"data": pages[page], "totalCount": 3, "page": page - 1, "size": 2})

    responses.add_callback(responses.GET, base, callback=cb)
    old = fetch.PAGE_SIZE
    fetch.PAGE_SIZE = 2
    try:
        rep = fetch.fetch_range(_client(), date(2026, 10, 1), date(2026, 10, 20), tmp_path, today=date(2026, 10, 20))
    finally:
        fetch.PAGE_SIZE = old
    assert rep.fetched == ["2026-10-01..2026-10-20"]
    saved = json.loads((tmp_path / "range" / "20261001_20261020.json").read_text())
    assert [r["seq_Id"] for r in saved] == ["1", "2", "3"]
    assert "from_date=01-10-2026" in responses.calls[0].request.url


@responses.activate
def test_fetch_symbols_blocked_aborts(tmp_path):
    responses.add(responses.GET, fetch.API.split("?")[0], status=403)
    c = _client(retries=1)
    rep = fetch.fetch_symbols(c, ["A", "B", "C", "D"], tmp_path, max_blocked=2)
    assert rep.aborted and rep.blocked == ["A", "B"]


@responses.activate
def test_download_skips_archived_and_stops_on_blocks(tmp_path):
    fetch.write_zst(fetch.archive_path(tmp_path, ARCH + "HAVE.xml", None), b"<xbrli:xbrl/>")
    responses.add(responses.GET, ARCH + "NEW.xml", body=_x("indas_tcs_consolidated.xml"))
    responses.add(responses.GET, ARCH + "NOTX.xml", body=b"<html>busy</html>")
    for n in ("B1", "B2", "B3"):
        responses.add(responses.GET, ARCH + f"{n}.xml", status=403)
    w = [fetch.Wanted(ARCH + n + ".xml", datetime(2026, 10, 1), n) for n in ("HAVE", "NEW", "NOTX", "B1", "B2", "B3")]
    rep = fetch.download(_client(xbrl=True, retries=1), w, tmp_path, max_blocked=2)
    assert rep.cached == ["HAVE.xml"] and rep.fetched == ["NEW.xml"]
    assert "NOTX.xml" in rep.failed and rep.aborted and rep.blocked == ["B1.xml", "B2.xml"]
    assert fetch.read_zst(tmp_path / "xbrl" / "2026-10" / "NEW.xml.zst") == _x("indas_tcs_consolidated.xml")
    rep2 = fetch.download(_client(xbrl=True), [fetch.Wanted(ARCH + "X.xml", None, "x")], tmp_path, max_files=0)
    assert rep2.skipped == ["X.xml"]


def test_wanted_skips_insurers_and_known():
    fs = listing.read_file(FX / "range_202610.json")
    todo, insurers = wanted(fs, {"202131"})
    keys = [w.key for w in todo]
    assert insurers == 1 and "210548" not in keys and "202131" not in keys
    assert keys[0] == "211073"


# build and point in time


def test_build_end_to_end_with_revision_and_pit(tmp_path):
    raw = _raw(tmp_path)
    out = tmp_path / "out"
    res = build.run(raw, out, _empty_hist(), workers=1)
    f = res.filings
    status = dict(f.select("filing_id", "status").iter_rows())
    assert status == {"200121": "ok", "202131": "ok", "202442": "ok", "210548": "skipped_insurer", "211073": "ok", "299999": "ok"}
    df = pl.read_parquet(store.out_path(out))
    assert df.columns == list(store.SCHEMA)
    assert df.height == 9
    tcs_q = df.filter((pl.col("symbol") == "TCS") & (pl.col("period_months") == 3)).sort("broadcast_at")
    assert tcs_q["profit_after_tax"].to_list() == [139_340_000_000, 139_440_000_000]
    assert tcs_q["is_revision"].to_list() == [False, True]
    assert tcs_q["isin"].to_list() == ["INE467B01029"] * 2
    bank = df.filter(pl.col("symbol") == "HDFCBANK").row(0, named=True)
    assert bank["format"] == "bank" and bank["nature"] == "standalone" and bank["revenue_from_operations"] is None
    sme = df.filter(pl.col("symbol") == "SPECTSTM").row(0, named=True)
    assert sme["format"] == "nonindas" and sme["period_months"] == 6 and sme["is_reporting_period"]

    before = store.as_of(df, date(2026, 10, 11), quarters_only=True).filter(pl.col("symbol") == "TCS")
    assert before["profit_after_tax"].to_list() == [139_340_000_000]
    after = store.as_of(df, date(2026, 10, 12), quarters_only=True).filter(pl.col("symbol") == "TCS")
    assert after["profit_after_tax"].to_list() == [139_440_000_000]
    assert store.as_of(df, datetime(2026, 10, 12, 17, 59), quarters_only=True).filter(pl.col("symbol") == "TCS")["profit_after_tax"].max() == 139_340_000_000
    assert store.as_of(df, date(2026, 10, 7)).is_empty()
    lat = store.latest(df)
    assert lat.height == 7 and lat.filter(pl.col("symbol") == "TCS", pl.col("period_months") == 6)["profit_after_tax"].item() == 273_540_000_000

    again = build.run(raw, out, _empty_hist(), workers=1)
    assert again.parsed == 0 and again.facts.equals(res.facts)

    shutil.rmtree(raw / "xbrl")
    fresh = build.run(raw, out, _empty_hist(), workers=1)
    assert fresh.parsed == 0 and fresh.facts.height == 9
    assert fresh.filings.filter(pl.col("status") == "ok").height == 5

    redone = build.run(_raw(tmp_path / "again"), out, _empty_hist(), reparse=True, workers=1)
    assert redone.parsed == 5 and redone.facts.height == 9


def test_build_keeps_versions_and_records_parse_errors(tmp_path):
    raw = _raw(tmp_path)
    bad = fetch.archive_path(raw, ARCH + "INTEGRATED_FILING_NBFC_INDAS_1742040_19102026075918_WEB.xml", datetime(2026, 10, 8))
    fetch.write_zst(bad, b"<html>oops</html>")
    res = build.run(raw, tmp_path / "out", _empty_hist(), workers=1)
    row = res.filings.filter(pl.col("filing_id") == "202442").row(0, named=True)
    assert row["status"] == "parse_error" and row["reason"] == "not_xbrl"
    q = store.quality(res.facts, res.filings)
    assert q["parse_error:not_xbrl"] == 1 and q["status:ok"] == 4


def test_isin_falls_back_to_symbol_history(tmp_path):
    raw = _raw(tmp_path)
    body = _x("nonindas_spectstm_standalone.xml").replace(b"INE0OL001018", b"NA")
    fetch.write_zst(fetch.archive_path(raw, ARCH + "INTEGRATED_FILING_NONINDAS_1754568_06112026022005_WEB.xml", datetime(2026, 10, 8)), body)
    hist = pl.DataFrame({"isin": ["INE0OL001018"], "symbol": ["SPECTSTM"], "valid_from": [date(2024, 1, 1)], "valid_to": [date(2026, 12, 1)]})
    res = build.run(raw, tmp_path / "out", hist, workers=1)
    assert res.facts.filter(pl.col("symbol") == "SPECTSTM")["isin"].item() == "INE0OL001018"


# CLI


def test_cli_fetch_needs_a_mode(tmp_path):
    r = runner.invoke(app, ["results", "fetch", "--data-dir", str(tmp_path)])
    assert r.exit_code == 2


def test_cli_download_dry_run_and_build(tmp_path):
    _raw(tmp_path / "data", archive=False)
    data = tmp_path / "data"
    r = runner.invoke(app, ["results", "download", "--dry-run", "--data-dir", str(data)])
    assert r.exit_code == 0, r.output
    said = " ".join(r.output.split())
    assert "1 insurer skipped" in said and "5 to fetch" in said
    assert raw_dir(data) == data / "raw" / "results" / "nse"
    _raw(tmp_path / "data2")
    shutil.move(str(tmp_path / "data2" / "raw" / "results" / "nse" / "xbrl"), str(raw_dir(data) / "xbrl"))
    r = runner.invoke(app, ["results", "build", "--data-dir", str(data)])
    assert r.exit_code == 0, r.output
    assert store.out_path(data / "out").exists() and store.filings_path(data / "out").exists()
    r = runner.invoke(app, ["results", "download", "--dry-run", "--data-dir", str(data)])
    said = " ".join(r.output.split())
    assert "5 already built" in said and "0 to fetch" in said
