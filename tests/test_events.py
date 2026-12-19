import json
from datetime import date, datetime
from pathlib import Path

import polars as pl
import pytest
import responses

from pipeline.events import parse, sources, store, xbrl
from pipeline.events.build import finish
from pipeline.events.client import NseBlockedError, NseClient, NseFetchError, NseNotFoundError

# Trimmed from NSE responses captured on 2026-12-13 (research/deals-insider-spike).
FX = Path(__file__).parent / "fixtures" / "events"


def _b(name: str) -> bytes:
    return (FX / name).read_bytes()


def test_deals_hist_csv_quirks():
    df = parse.deals_csv(_b("deals_hist_bulk_201003.csv"), "bulk")
    assert df.schema == pl.Schema(store.DEALS_SCHEMA)
    r = df.row(0, named=True)
    assert r["date"] == date(2010, 3, 2)
    assert r["symbol"] == "AMAR"
    assert r["qty"] == 245223
    assert r["price"] == 61.49
    assert r["value"] == pytest.approx(245223 * 61.49)
    assert r["side"] == "BUY"
    assert r["remarks"] is None
    assert df.row(2, named=True)["client_norm"] == "A K G SECURITIES AND CONSULTANCY LTD"


def test_deals_latest_block_has_no_remarks_column():
    df = parse.deals_csv(_b("deals_latest_block.csv"), "block")
    assert df.height == 3
    assert set(df["deal_type"]) == {"block"}
    assert df["remarks"].null_count() == 3
    assert df["date"].unique().to_list() == [date(2026, 12, 11)]


def test_client_norm_and_prop():
    assert parse.norm_client("Kotak Mahindra Mutual Fund .") == "KOTAK MAHINDRA MUTUAL FUND"
    assert parse.norm_client("HRTI PRIVATE LIMITED") == "HRTI PVT LTD"
    assert parse.is_prop(parse.norm_client("HRTI PRIVATE LIMITED"))
    assert parse.is_prop(parse.norm_client("JUNOMONETA FINSOL PRIVATE LIMITED"))
    assert not parse.is_prop(parse.norm_client("SBI MUTUAL FUND"))


def test_pit_legacy():
    df = parse.pit_legacy(_b("pit_legacy.json"))
    assert df.schema == pl.Schema(store.INSIDER_SCHEMA)
    r = df.row(0, named=True)
    assert r["broadcast_at"] == datetime(2023, 3, 31, 21, 0)
    assert r["side"] == "BUY"
    assert r["record_id"] == "460414"
    assert r["filing_id"] == "1144059"
    assert r["price"] == pytest.approx(38458000 / 400000)
    assert r["intimated_on"] is None
    assert r["exchange"] is None
    assert r["source"] == "pit" and r["submission"] == "Original"


def test_xbrl_new_taxonomy_scales_fraction_to_percent():
    facts = xbrl.parse_xml(_b("pit_new.xml"))
    assert facts["top"]["isin"] == "INE898S01029"
    row = facts["rows"][0]
    assert row["pre_pct"] == pytest.approx(47.39)
    assert row["post_pct"] == pytest.approx(47.95)
    assert row["n"] == 1


def test_ixbrl_matches_xml_of_same_filing():
    a = xbrl.parse_ixbrl(_b("pit_new_ixbrl.html"))
    b = xbrl.parse_xml(_b("pit_new_same.xml"))
    assert a["top"]["isin"] == b["top"]["isin"] == "INE466L01038"
    ra, rb = a["rows"][0], b["rows"][0]
    for k in ("person", "txn_type", "mode", "trade_from", "intimated_on", "pre_pct", "post_pct"):
        assert ra[k] == rb[k], k
    assert parse.num(ra["value"]) == parse.num(rb["value"]) == 5884000


def test_xbrl_legacy_taxonomy():
    facts = xbrl.parse_xml(_b("pit_legacy.xml"))
    assert facts["top"] == {"symbol": "M&M", "isin": "INE101A01026"}
    assert facts["rows"][0]["txn_type"] == "Sell"


def test_xbrl_rejects_non_filing():
    with pytest.raises(xbrl.XbrlParseError):
        xbrl.parse_xml(b"<html>404</html>")


def test_sast_reg29_sides():
    df = parse.sast_reg29(_b("sast_reg29.json"))
    assert df.schema == pl.Schema(store.SAST_SCHEMA)
    assert df["side"].to_list() == ["BUY", "BUY", "SELL", "SELL"]
    r = df.row(0, named=True)
    assert r["regulation"] == "29(2)"
    assert r["is_promoter"] is True
    assert r["qty"] == 4000 and r["pct"] == 0.01
    assert r["trade_from"] == date(2026, 11, 23)
    assert df.row(2, named=True)["qty"] == 250000


def test_sast_sdd():
    df = parse.sast_sdd(_b("sast_sdd.json"))
    r = df.row(0, named=True)
    assert r["source"] == "sdd"
    assert r["broadcast_at"] == datetime(2026, 6, 10, 2, 0)
    assert r["side"] == "SELL"
    assert r["trade_to"] == date(2025, 12, 16)
    assert r["regulation"] is None
    assert parse.name("LALIT SURAJMAL KANODIA  .") == "LALIT SURAJMAL KANODIA"
    assert parse.name("A.K. SHAH & CO.") == "A.K. SHAH & CO"
    assert parse.txt("NA") is None and parse.txt("Not Disc.") is None


def test_pledges():
    df = parse.pledges(_b("pledges.json"))
    assert df.schema == pl.Schema(store.PLEDGES_SCHEMA)
    r = df.row(0, named=True)
    assert r["broadcast_at"] == datetime(2026, 12, 8, 11, 11, 35)
    assert r["event"] == "Creation"
    assert r["pre_pct"] == 0.0 and r["post_pct"] == 13.21
    assert r["filing_id"] == "43808"


HIST = pl.DataFrame(
    {
        "isin": ["INE916Y01019", "INE916Y01027", "INE787G01011", "INE002A01018"],
        "symbol": ["AFIL", "AFIL", "AMAR", "RELIANCE"],
        "valid_from": [date(2024, 6, 26), date(2025, 4, 17), date(2010, 1, 4), date(2010, 1, 4)],
        "valid_to": [date(2025, 4, 16), date(2026, 12, 11), date(2013, 12, 9), date(2026, 12, 11)],
    }
)


def test_attach_isin_at_record_date():
    df = pl.DataFrame(
        {
            "symbol": ["AFIL", "AFIL", "AMAR", "AMAR", "RELIANCE", "NEWSME", "GONE"],
            "date": [date(2025, 1, 2), date(2026, 12, 14), date(2013, 12, 20), date(2015, 1, 1), date(2026, 12, 20), date(2026, 1, 1), date(2026, 1, 1)],
            "isin": [None, None, None, None, "XBRLWINS", None, None],
        }
    )
    out = store.attach_isin(df, HIST, {"NEWSME": "INE0SME01010", "AMAR": "WRONG"}, on="date")
    assert out["isin"].to_list() == [
        "INE916Y01019",
        "INE916Y01027",
        "INE787G01011",
        None,
        "XBRLWINS",
        "INE0SME01010",
        None,
    ]


def test_dedupe_and_merge_upserts(tmp_path: Path):
    a = parse.deals_csv(_b("deals_hist_bulk_201003.csv"), "bulk")
    a = finish(a, "deals", HIST, {})
    assert a["isin"].to_list()[:2] == ["INE787G01011"] * 2
    res = store.merge_years(a, "deals", tmp_path)
    assert res == {2010: (0, a.height)}
    b = pl.concat([a.head(2).with_columns(pl.lit("late fix").alias("remarks")), a.head(2)])
    res = store.merge_years(finish(b, "deals", HIST, {}), "deals", tmp_path)
    assert res == {2010: (a.height, a.height)}
    out = pl.read_parquet(store.year_path(tmp_path, "deals", 2010))
    assert out.schema == pl.Schema(store.DEALS_SCHEMA)
    assert out.height == out.unique(store.KEYS["deals"]).height
    assert out.select("symbol", "date").rows() == sorted(out.select("symbol", "date").rows())
    assert str(store.year_path(tmp_path, "deals", 2010)).endswith("events/deals/year=2010/deals_2010.parquet")


def test_insider_merge_splits_years(tmp_path: Path):
    df = parse.pit_legacy(_b("pit_legacy.json"))
    later = df.head(1).with_columns(
        pl.lit(datetime(2024, 1, 2, 10, 0)).alias("broadcast_at"), pl.lit("x1").alias("record_id")
    )
    res = store.merge_years(pl.concat([df, later]), "insider", tmp_path)
    assert set(res) == {2023, 2024}


def test_windows_monthly():
    w = list(sources.windows(date(2026, 1, 15), date(2026, 3, 3)))
    assert w == [
        (date(2026, 1, 15), date(2026, 1, 31)),
        (date(2026, 2, 1), date(2026, 2, 28)),
        (date(2026, 3, 1), date(2026, 3, 3)),
    ]


class FakeClient:
    def __init__(self, routes: dict[str, bytes]):
        self.routes = routes
        self.calls: list[str] = []
        self.requests = 0

    def get(self, url: str) -> bytes:
        self.calls.append(url)
        self.requests += 1
        if url in self.routes:
            return self.routes[url]
        raise NseNotFoundError(url)


def test_collect_insider_new_regime_with_ixbrl_fallback(tmp_path: Path):
    listing = _b("pitgg.json")
    xml5167 = "https://nsearchives.nseindia.in/corporate/xbrl/IT_12987_WebXMLFile_20261211_223927744.xml"
    rows = json.loads(listing)["data"]
    ix5148 = rows[1]["ixbrl"]
    url = sources.PIT_GG.format(f="11-12-2026", t="11-12-2026")
    client = FakeClient({url: listing, xml5167: _b("pit_new.xml"), ix5148: _b("pit_new_ixbrl.html")})
    st = sources.Stats()
    df = sources.collect_insider(client, tmp_path, date(2026, 12, 11), date(2026, 12, 11), date(2026, 12, 13), st)
    assert st.filings == 3
    assert st.ixbrl_used == 1
    assert st.xbrl_missing == ["5166"]
    assert set(df["filing_id"]) == {"5167", "5148"}
    r = df.filter(pl.col("filing_id") == "5167").row(0, named=True)
    assert r["record_id"] == "5167:1"
    assert r["source"] == "pit_xbrl"
    assert r["isin"] == "INE898S01029"
    assert r["broadcast_at"] == datetime(2026, 12, 11, 22, 39, 27)
    assert r["price"] == pytest.approx(4539847 / 20000, rel=1e-4)
    n = len(client.calls)
    sources.collect_insider(client, tmp_path, date(2026, 12, 11), date(2026, 12, 11), date(2026, 12, 13), sources.Stats())
    again = client.calls[n:]
    assert xml5167 not in again and ix5148 not in again
    assert rows[2]["xmlFileName"] in again


def test_collect_reuses_settled_window(tmp_path: Path):
    url = sources.PLEDGES.format(f="01-12-2023", t="31-12-2023")
    client = FakeClient({url: _b("pledges.json")})
    for _ in range(2):
        df = sources.collect_pledges(client, tmp_path, date(2023, 12, 1), date(2023, 12, 31), date(2026, 12, 13), sources.Stats())
    assert client.calls == [url]
    assert df.height == 3


@responses.activate
def test_client_403_stops_without_retry():
    responses.add(responses.GET, "https://www.nseindia.com/api/x", status=403)
    c = NseClient(min_interval=0, backoff_seconds=0)
    with pytest.raises(NseBlockedError):
        c.get("https://www.nseindia.com/api/x")
    assert len(responses.calls) == 1


@responses.activate
def test_client_retries_5xx_then_follows_redirect():
    responses.add(responses.GET, "https://www.nseindia.com/api/y", status=503)
    responses.add(
        responses.GET, "https://www.nseindia.com/api/y", status=301, headers={"Location": "https://www.nseindia.in/api/y"}
    )
    responses.add(responses.GET, "https://www.nseindia.in/api/y", body=b'{"data":[]}')
    c = NseClient(min_interval=0, backoff_seconds=0)
    assert c.get("https://www.nseindia.com/api/y") == b'{"data":[]}'
    assert responses.calls[0].request.headers["User-Agent"] == "Mozilla/5.0"


@responses.activate
def test_client_gives_up_and_404():
    responses.add(responses.GET, "https://www.nseindia.com/api/z", status=502)
    responses.add(responses.GET, "https://www.nseindia.com/api/n", status=404)
    c = NseClient(min_interval=0, backoff_seconds=0, retries=2)
    with pytest.raises(NseFetchError):
        c.get("https://www.nseindia.com/api/z")
    assert len(responses.calls) == 3
    with pytest.raises(NseNotFoundError):
        c.get("https://www.nseindia.com/api/n")


def test_check_json_refuses_html():
    with pytest.raises(NseFetchError):
        sources._check_json(b"<html>Access Denied</html>")
    with pytest.raises(NseFetchError):
        sources._check_deals_csv(b"<html>")


def _insider_row(**kw):
    base = {
        "broadcast_at": datetime(2024, 3, 1, 10, 0), "symbol": "NEW", "isin": "INE000A01010", "person": "A",
        "qty": 100, "value": 5.0, "pre_qty": 10, "post_qty": 110, "mode": "Market Purchase",
        "trade_from": date(2024, 2, 28), "trade_to": date(2024, 2, 28), "record_id": "1", "filing_id": "f1",
    }  # fmt: skip
    return {**base, **kw}


def test_insider_dedupe_cross_symbol_same_isin_keeps_latest():
    df = store.frame(
        "insider",
        [
            _insider_row(symbol="OLD", record_id="1", broadcast_at=datetime(2024, 3, 1, 10, 0)),
            _insider_row(symbol="NEW", record_id="2", broadcast_at=datetime(2024, 3, 1, 10, 30)),
            _insider_row(symbol="OLD", record_id="3", qty=7),
        ],
    )
    out = store.dedupe(df, "insider")
    assert sorted(out["record_id"]) == ["2", "3"]


def test_insider_dedupe_keeps_distinct_filings():
    df = store.frame(
        "insider",
        [
            _insider_row(symbol="AAA", record_id="1", isin="INE000A01010"),
            _insider_row(symbol="BBB", record_id="2", isin="INE000B01010"),
            _insider_row(symbol="AAA", record_id="3", isin=None),
            _insider_row(symbol="CCC", record_id="4", isin="INE000A01010", broadcast_at=datetime(2024, 6, 1)),
            _insider_row(symbol="AAA", record_id="5", filing_id="f2"),
        ],
    )
    out = store.dedupe(df, "insider")
    assert sorted(out["record_id"]) == ["1", "2", "3", "4", "5"]


def test_attach_isin_renamed_symbol_before_first_interval():
    hist = pl.DataFrame(
        {"isin": ["INE155A01022"], "symbol": ["TMPV"], "valid_from": [date(2025, 10, 24)], "valid_to": [date(2026, 12, 11)]}
    )
    df = store.frame("insider", [_insider_row(symbol="TMPV", isin=None, broadcast_at=datetime(2018, 8, 20, 21, 21))])
    out = store.attach_isin(df, hist, {}, on="broadcast_at")
    assert out["isin"].to_list() == ["INE155A01022"]


def test_attach_isin_far_after_last_interval_stays_null():
    hist = pl.DataFrame(
        {
            "isin": ["INE1", "INE2"],
            "symbol": ["GONE", "LIVE"],
            "valid_from": [date(2010, 1, 1), date(2010, 1, 1)],
            "valid_to": [date(2015, 1, 1), date(2026, 1, 1)],
        }
    )
    df = store.frame("insider", [_insider_row(symbol="GONE", isin=None, broadcast_at=datetime(2020, 1, 1))])
    out = store.attach_isin(df, hist, {}, on="broadcast_at")
    assert out["isin"].to_list() == [None]


def _hist(rows):
    return pl.DataFrame(
        {
            "isin": [r[0] for r in rows],
            "symbol": [r[1] for r in rows],
            "valid_from": [r[2] for r in rows],
            "valid_to": [r[3] for r in rows],
        }
    )


def _attach_dates(hist, symbol, days):
    rows = [_insider_row(symbol=symbol, isin=None, record_id=str(i), broadcast_at=datetime.combine(d, datetime.min.time())) for i, d in enumerate(days)]
    return store.attach_isin(store.frame("insider", rows), hist, {}, on="broadcast_at")["isin"].to_list()


def test_attach_isin_rename_chain_follows_predecessor_isins():
    hist = _hist([
        ("INE483S01012", "INFIBEAM", date(2016, 4, 4), date(2017, 8, 31)),
        ("INE483S01020", "INFIBEAM", date(2017, 9, 1), date(2026, 2, 2)),
        ("INE483S01020", "CCAVENUE", date(2026, 2, 3), date(2026, 10, 12)),
        ("INE483S01038", "CCAVENUE", date(2026, 10, 19), date(2026, 12, 11)),
    ])  # fmt: skip
    got = _attach_dates(hist, "CCAVENUE", [date(2016, 12, 9), date(2019, 5, 1), date(2026, 11, 1)])
    assert got == ["INE483S01012", "INE483S01020", "INE483S01038"]


def test_attach_isin_multi_hop_rename():
    hist = _hist([
        ("INE435A01028", "APPAPER", date(2010, 1, 4), date(2014, 1, 20)),
        ("INE435A01028", "IPAPPM", date(2014, 1, 21), date(2020, 1, 21)),
        ("INE435A01028", "ANDPAPER", date(2020, 1, 22), date(2020, 3, 4)),
        ("INE435A01028", "ANDHRAPAP", date(2020, 3, 5), date(2024, 9, 10)),
        ("INE435A01051", "ANDHRAPAP", date(2024, 9, 11), date(2026, 12, 11)),
    ])  # fmt: skip
    assert _attach_dates(hist, "ANDHRAPAP", [date(2016, 6, 27)]) == ["INE435A01028"]


def test_attach_isin_single_isin_symbol_uses_predecessor_older_isin():
    hist = _hist([
        ("INE545A01016", "HEG", date(2010, 1, 4), date(2024, 10, 17)),
        ("INE545A01024", "HEG", date(2024, 10, 18), date(2026, 9, 21)),
        ("INE545A01024", "HEGAM", date(2026, 9, 22), date(2026, 12, 11)),
    ])  # fmt: skip
    assert _attach_dates(hist, "HEGAM", [date(2017, 6, 30), date(2025, 1, 6)]) == ["INE545A01016", "INE545A01024"]


def test_attach_isin_no_predecessor_needs_first_serial():
    hist = _hist([
        ("INE625X01018", "SILVERTUC", date(2022, 5, 12), date(2024, 1, 1)),
        ("INE625X01026", "SILVERTUC", date(2024, 1, 2), date(2026, 12, 11)),
        ("INE632X01022", "SHRENIK", date(2019, 8, 2), date(2020, 3, 1)),
        ("INE632X01030", "SHRENIK", date(2020, 3, 2), date(2026, 12, 11)),
    ])  # fmt: skip
    assert _attach_dates(hist, "SILVERTUC", [date(2018, 3, 14)]) == ["INE625X01018"]
    assert _attach_dates(hist, "SHRENIK", [date(2017, 8, 23)]) == [None]


def test_attach_isin_predecessor_symbol_reused_by_other_issuer_stays_null():
    hist = _hist([
        ("INE111A01011", "OLDCO", date(2010, 1, 4), date(2012, 1, 1)),
        ("INE222B01012", "OLDCO", date(2015, 1, 1), date(2020, 1, 1)),
        ("INE222B01012", "NEWCO", date(2020, 1, 2), date(2026, 12, 11)),
    ])  # fmt: skip
    got = _attach_dates(hist, "NEWCO", [date(2011, 1, 1), date(2013, 6, 1), date(2016, 1, 1)])
    assert got == [None, None, "INE222B01012"]


def test_attach_isin_gap_between_same_isin_intervals():
    hist = _hist([
        ("INE900L01010", "MBAPL", date(2015, 1, 1), date(2016, 1, 1)),
        ("INE900L01010", "MBAPL", date(2018, 1, 1), date(2026, 12, 11)),
        ("INE111Q01013", "PDSL", date(2015, 1, 1), date(2016, 1, 1)),
        ("INE111Q01021", "PDSL", date(2018, 1, 1), date(2026, 12, 11)),
    ])  # fmt: skip
    assert _attach_dates(hist, "MBAPL", [date(2017, 1, 1)]) == ["INE900L01010"]
    assert _attach_dates(hist, "PDSL", [date(2017, 1, 1)]) == [None]
