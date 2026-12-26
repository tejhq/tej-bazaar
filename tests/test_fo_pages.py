import json
from datetime import date

import polars as pl

from pipeline.fo_pages import fo_pages
from pipeline.fo_stats import compute_fo_stats
from tests.test_fo_stats import D1, D2, E1, E2, _fut, _opt, _rows

GREEKS = {"symbol": pl.Utf8, "date": pl.Date, "expiry": pl.Date, "strike": pl.Float64, "option_type": pl.Utf8, "iv": pl.Float64}


def _build(rows, greeks=()):
    df = _rows(rows)
    pages = fo_pages(compute_fo_stats(df), df, pl.DataFrame(list(greeks), schema=GREEKS, orient="row"))
    json.dumps(pages, allow_nan=False)
    return pages


def test_a_page_holds_the_strikes_near_the_underlying_and_totals_over_all_expiries():
    rows = [_opt(D2, "ABC", E1, 10.0 * k, t, 100 * k, contracts=t == "CE") for k in range(1, 41) for t in ("CE", "PE")]
    rows += [_opt(D2, "ABC", E2, 200.0, "CE", 1000), _opt(D2, "ABC", E2, 200.0, "PE", 3000)]
    rows += [_fut(D1, "ABC", E1, 199.0, 40, 0), _fut(D2, "ABC", E1, 201.0, 50, 10), _fut(D2, "ABC", E2, 203.0, 7, 7)]
    pages = _build(rows, [("ABC", D2, E1, 200.0, "CE", 0.21)])
    assert pages["date"] == D2.isoformat()
    [p] = pages["symbols"]
    assert p["spot"] == 201.0 and p["near"]["expiry"] == E1.isoformat()
    assert [c["strike"] for c in p["chain"]] == [10.0 * k for k in range(12, 29)]
    [atm] = [c for c in p["chain"] if c["atm"]]
    assert atm["strike"] == 200.0 and atm["ce"]["iv"] == 0.21 and atm["ce"]["oi"] == 2000
    assert atm["pe"]["close"] is None and atm["pe"]["iv"] is None
    assert len(p["expiries"]) == 2
    total = sum(100 * k for k in range(1, 41))
    assert p["days"][0]["fut_oi"] == 57 and p["days"][0]["pcr"] == round((total + 3000) / (total + 1000), 4)
    assert p["oi"] == [[D1.isoformat(), 40], [D2.isoformat(), 57]]


def test_on_expiry_day_the_page_shows_the_next_expiry_and_skips_symbols_without_options():
    rows = [_opt(E1, "ABC", e, 100.0, t, 5) for e in (E1, E2) for t in ("CE", "PE")]
    rows += [_fut(E1, "ABC", E1, 100.0, 1, 0), _fut(E1, "ABC", E2, 101.0, 1, 0), _fut(E1, "XYZ", E2, 9.0, 1, 0)]
    [p] = _build(rows)["symbols"]
    assert (p["symbol"], p["near"]["expiry"]) == ("ABC", E2.isoformat())


def test_history_stops_a_year_back():
    rows = [_opt(d, "ABC", E2, 100.0, t, 5) for d in (date(2024, 5, 2), D1) for t in ("CE", "PE")]
    rows += [_fut(d, "ABC", E2, 100.0, 1, 0) for d in (date(2024, 5, 2), D1)]
    assert [d for d, _ in _build(rows)["symbols"][0]["oi"]] == [D1.isoformat()]
