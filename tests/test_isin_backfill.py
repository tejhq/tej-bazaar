from datetime import date

import polars as pl

from pipeline.isin_backfill import action_anchors, apply_isin_anchors, isin_anchors, series_key


def _frame():
    rows = [
        # last legacy day: AAA, BBB, GONE trade without ISIN
        (date(2011, 12, 30), "AAA", None), (date(2011, 12, 30), "BBB", None), (date(2011, 12, 30), "GONE", None),
        # first ISIN day: AAA, BBB continue; NEWCO appears; GONE is absent
        (date(2012, 1, 2), "AAA", "INAAA"), (date(2012, 1, 2), "BBB", "INBBB"), (date(2012, 1, 2), "NEWCO", "INNEW"),
        # earlier legacy rows
        (date(2010, 5, 3), "AAA", None), (date(2010, 5, 3), "GONE", None),
        # a later reuse of GONE's ticker by a different company must not leak backwards
        (date(2015, 3, 2), "GONE", "INREUSED"),
    ]
    return pl.DataFrame(rows, schema=["date", "symbol", "isin"], orient="row")


def test_anchors_require_continuity_across_cutover():
    a = isin_anchors(_frame())
    assert a.to_dicts() == [{"symbol": "AAA", "isin": "INAAA"}, {"symbol": "BBB", "isin": "INBBB"}]


def test_apply_fills_only_null_rows_of_anchored_symbols():
    f = _frame()
    out = apply_isin_anchors(f, isin_anchors(f)).sort(["date", "symbol"])
    got = {(r["date"], r["symbol"]): r["isin"] for r in out.to_dicts()}
    assert got[(date(2010, 5, 3), "AAA")] == "INAAA"
    assert got[(date(2011, 12, 30), "BBB")] == "INBBB"
    assert got[(date(2010, 5, 3), "GONE")] is None
    assert got[(date(2015, 3, 2), "GONE")] == "INREUSED"
    assert got[(date(2012, 1, 2), "NEWCO")] == "INNEW"


def test_no_cutover_means_no_anchors():
    all_have = pl.DataFrame({"date": [date(2020, 1, 1)], "symbol": ["A"], "isin": ["X"]})
    assert isin_anchors(all_have).is_empty()
    assert apply_isin_anchors(all_have, isin_anchors(all_have)).equals(all_have)


def test_series_key_uses_symbol_when_isin_missing():
    f = pl.DataFrame({"symbol": ["A", "B"], "isin": [None, "X"]})
    assert f.with_columns(series_key().alias("k"))["k"].to_list() == ["sym:A", "X"]


def test_symbol_with_isin_before_the_cutover_is_anchored():
    # THEMISMED: no ISIN to 2011-06-20, then INE083B01016 from 2011-06-22, months before the cutover.
    rows = [
        (date(2011, 6, 17), "THEMISMED", None), (date(2011, 6, 20), "THEMISMED", None),
        (date(2011, 6, 22), "THEMISMED", "INE083B01016"), (date(2011, 12, 30), "AAA", None),
        (date(2012, 1, 2), "AAA", "INAAA"),
        (date(2011, 3, 1), "LATE", None), (date(2011, 9, 1), "LATE", "INLATE"),
    ]
    a = isin_anchors(pl.DataFrame(rows, schema=["date", "symbol", "isin"], orient="row"))
    assert a.to_dicts() == [{"symbol": "AAA", "isin": "INAAA"}, {"symbol": "THEMISMED", "isin": "INE083B01016"}]


def test_symbol_anchor_needs_no_market_wide_cutover():
    rows = [(date(2010, 1, 4), "A", "INA"), (date(2011, 6, 20), "T", None), (date(2011, 6, 22), "T", "INT")]
    a = isin_anchors(pl.DataFrame(rows, schema=["date", "symbol", "isin"], orient="row"))
    assert a.to_dicts() == [{"symbol": "T", "isin": "INT"}]


def _acts(rows):
    return pl.DataFrame(rows, schema=["symbol", "isin", "ex_date"], orient="row")


def test_action_anchor_names_a_symbol_delisted_before_the_cutover():
    prices = pl.DataFrame(
        [(date(2010, 1, 4), "GONE", None), (date(2010, 9, 2), "GONE", None), (date(2012, 1, 2), "LIVE", "INL")],
        schema=["date", "symbol", "isin"], orient="row",
    )
    acts = _acts([("GONE", "INGONE", date(2010, 9, 20))])
    assert isin_anchors(prices).to_dicts() == []
    assert isin_anchors(prices, acts).to_dicts() == [{"symbol": "GONE", "isin": "INGONE"}]


def test_action_anchor_ignores_far_or_conflicting_or_reused_symbols():
    prices = pl.DataFrame(
        [
            (date(2010, 1, 4), "FAR", None), (date(2010, 6, 1), "FAR", None),
            (date(2010, 1, 4), "TWO", None), (date(2010, 6, 1), "TWO", None),
            (date(2010, 1, 4), "NULLISIN", None),
        ],
        schema=["date", "symbol", "isin"], orient="row",
    )
    acts = _acts([
        ("FAR", "INFAR", date(2015, 9, 18)),
        ("TWO", "INA", date(2010, 3, 1)), ("TWO", "INB", date(2010, 4, 1)),
        ("NULLISIN", None, date(2010, 3, 1)),
        ("NOPRICES", "INX", date(2010, 3, 1)),
    ])
    assert action_anchors(prices, acts).is_empty()


def test_cutover_anchor_wins_over_action_anchor():
    prices = pl.DataFrame(
        [(date(2011, 12, 30), "AAA", None), (date(2012, 1, 2), "AAA", "INAAA")],
        schema=["date", "symbol", "isin"], orient="row",
    )
    acts = _acts([("AAA", "INOTHER", date(2011, 12, 30))])
    assert isin_anchors(prices, acts).to_dicts() == [{"symbol": "AAA", "isin": "INAAA"}]
