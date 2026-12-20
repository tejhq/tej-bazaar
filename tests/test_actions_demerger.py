from datetime import date, timedelta

import polars as pl
import pytest

from pipeline.actions import (
    CorporateAction,
    back_adjust,
    compute_action_factors,
    compute_action_factors_with_audit,
    demerger_factor,
    to_polars,
)


def test_factor_is_open_over_prev_close():
    d = demerger_factor(2841.85, 2580.0, 2619.85, 0.01)
    assert d.status == "adjusted"
    assert d.factor == pytest.approx(2580.0 / 2841.85)
    assert d.reason == ""


def test_same_day_dividend_is_taken_out():
    d = demerger_factor(100.0, 76.0, 76.0, 0.01, other_factor=0.95)
    assert d.factor == pytest.approx(0.8)


@pytest.mark.parametrize(
    ("prev", "open_", "close", "sigma", "reason"),
    [
        (None, 90.0, 90.0, 0.01, "no_price"),
        (100.0, 0.0, 90.0, 0.01, "no_price"),
        (100.0, 101.0, 101.0, 0.01, "no_drop"),
        (100.0, 99.5, 99.0, None, "within_noise"),
        (100.0, 96.0, 96.0, 0.02, "within_noise"),
        (100.0, 1.0, 1.0, 0.01, "implausible_factor"),
        (100.0, 50.0, 70.0, 0.01, "open_close_disagree"),
    ],
)
def test_skip_rules(prev, open_, close, sigma, reason):
    d = demerger_factor(prev, open_, close, sigma)
    assert d.status == "skipped"
    assert d.factor == 1.0
    assert d.reason == reason


def test_deep_and_missing_history_are_flagged_but_applied():
    d = demerger_factor(300.0, 15.0, 15.5, None)
    assert d.status == "adjusted"
    assert d.factor == pytest.approx(0.05)
    assert set(d.reason.split(",")) == {"deep", "no_noise_history"}


def _series(isin: str, n: int, ex: date, prev_close: float, ex_open: float, ex_close: float):
    rows = []
    d0 = ex - timedelta(days=n)
    for i in range(n):
        d = d0 + timedelta(days=i)
        c = prev_close * (1.0 + 0.002 * ((-1) ** i))
        rows.append((isin, d, c * (1.0 + 0.001 * ((-1) ** (i // 2))), c))
    rows[-1] = (isin, rows[-1][1], prev_close, prev_close)
    rows.append((isin, ex, ex_open, ex_close))
    rows.append((isin, ex + timedelta(days=1), ex_close, ex_close))
    return rows


def _prices(rows):
    return pl.DataFrame(
        rows, schema={"isin": pl.Utf8, "date": pl.Date, "open": pl.Float64, "close": pl.Float64},
        orient="row",
    )


def _demerger(isin: str, ex: date, symbol: str = "P") -> CorporateAction:
    return CorporateAction(
        exchange="NSE", symbol=symbol, isin=isin, company=symbol,
        ex_date=ex, record_date=None, type="demerger", raw_subject="Demerger",
    )


EX = date(2024, 6, 1)


def test_back_adjust_removes_the_ex_date_cliff():
    prices = _prices(_series("INE1", 60, EX, 200.0, 120.0, 126.0))
    factors, audit = compute_action_factors_with_audit(to_polars([_demerger("INE1", EX)]), prices)
    assert factors["factor"][0] == pytest.approx(0.6)
    row = audit.row(0, named=True)
    assert row["status"] == "adjusted"
    assert row["method"] == "ex_open"
    assert row["value"] == pytest.approx(80.0)
    assert row["prev_close"] == 200.0 and row["session_open"] == 120.0
    out = back_adjust(prices, factors).sort("date")
    prev = out.filter(pl.col("date") < EX)["adj_close"][-1]
    on = out.filter(pl.col("date") == EX)["adj_close"][0]
    assert prev == pytest.approx(120.0)
    assert on / prev - 1 == pytest.approx(126.0 / 120.0 - 1)


def test_noise_level_drop_is_not_applied():
    prices = _prices(_series("INE1", 60, EX, 200.0, 199.0, 199.0))
    factors, audit = compute_action_factors_with_audit(to_polars([_demerger("INE1", EX)]), prices)
    assert factors["factor"][0] == 1.0
    assert audit["reason"][0] == "within_noise"


def test_repeated_demerger_row_applies_once():
    prices = _prices(_series("INE1", 60, EX, 200.0, 120.0, 120.0))
    actions = to_polars([_demerger("INE1", EX), _demerger("INE1", EX, symbol="P2")])
    f = compute_action_factors(actions, prices)
    assert sorted(f["factor"].to_list()) == pytest.approx([0.6, 1.0])


def test_without_open_column_demerger_is_skipped():
    prices = _prices(_series("INE1", 60, EX, 200.0, 120.0, 120.0)).drop("open")
    factors, audit = compute_action_factors_with_audit(to_polars([_demerger("INE1", EX)]), prices)
    assert factors["factor"][0] == 1.0
    assert audit["reason"][0] == "no_open_column"


def test_stale_previous_session_is_skipped():
    rows = [("INE1", EX - timedelta(days=40), 200.0, 200.0), ("INE1", EX, 120.0, 120.0)]
    factors, audit = compute_action_factors_with_audit(to_polars([_demerger("INE1", EX)]), _prices(rows))
    assert factors["factor"][0] == 1.0
    assert audit["reason"][0] == "stale_prev_session"


def test_same_day_dividend_is_not_counted_twice():
    prices = _prices(_series("INE1", 60, EX, 200.0, 114.0, 114.0))
    div = CorporateAction(
        exchange="NSE", symbol="P", isin="INE1", company="P", ex_date=EX,
        record_date=None, type="dividend", cash_amount=10.0,
    )
    factors, audit = compute_action_factors_with_audit(to_polars([div, _demerger("INE1", EX)]), prices)
    total = factors["factor"].product()
    assert total == pytest.approx(114.0 / 200.0)
    assert audit["other_factor"][0] == pytest.approx(0.95)


def test_other_instruments_are_untouched():
    prices = pl.concat([
        _prices(_series("INE1", 60, EX, 200.0, 120.0, 120.0)),
        _prices(_series("INE2", 60, EX, 50.0, 30.0, 30.0)),
    ])
    factors = compute_action_factors(to_polars([_demerger("INE1", EX)]), prices)
    out = back_adjust(prices, factors).filter(pl.col("isin") == "INE2")
    assert out["adj_close"].to_list() == out["close"].to_list()
    assert set(out["adj_factor_cumulative"].to_list()) == {1.0}
