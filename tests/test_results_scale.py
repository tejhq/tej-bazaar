"""Power-of-ten slips in amounts, and bank ratios filed 100x too small."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import polars as pl
import pytest

from pipeline.results import build, scale, store

HIST = pl.DataFrame(schema={"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date})
STARTS = [date(2024, 1, 1), date(2024, 4, 1), date(2024, 7, 1), date(2024, 10, 1), date(2025, 1, 1)]
ENDS = [date(2024, 3, 31), date(2024, 6, 30), date(2024, 9, 30), date(2024, 12, 31), date(2025, 3, 31)]
MONEY = ("total_income", "total_expenses", "depreciation", "finance_costs", "profit_after_tax", "paid_up_equity_capital")
Q = {
    "symbol": "AAA", "company": "AAA Limited", "nature": "standalone", "format": "indas", "status": "ok", "isin_xbrl": "INE000A01011",
    "is_reporting_period": True, "is_revision": False, "face_value": 10.0, "basic_eps": 10.0,
    "total_income": 1e9, "total_expenses": 9e8, "depreciation": 3e7, "finance_costs": 2e7, "profit_after_tax": 1e8, "paid_up_equity_capital": 1e8,
}
BANK = {
    "format": "bank", "total_income": 1.1e10, "interest_earned": 1e10, "gross_npa": 8e9, "net_npa": 2e9, "gross_npa_ratio": 0.02,
    "net_npa_ratio": 0.005, "cet1_ratio": 0.15, "additional_tier1_ratio": 0.001, "return_on_assets": 0.01, "profit_after_tax": 1.2e9,
}
SMALL = {"gross_npa_ratio": 0.0002, "net_npa_ratio": 0.0001, "cet1_ratio": 0.0015, "return_on_assets": 0.0001}


def _times(k: float, row: dict | None = None) -> dict:
    row = row or Q
    return {f: row[f] * k for f in MONEY}


def _quarters(n: int = 5, first_id: int = 1, **kw) -> list[dict]:
    return [
        {**Q, "filing_id": str(first_id + i), "period_start": STARTS[i], "period_end": ENDS[i], "period_months": 3,
         "broadcast_at": datetime.combine(ENDS[i], datetime.min.time()) + timedelta(days=30), **kw}
        for i in range(n)
    ]


def _assemble(rows: list[dict]) -> pl.DataFrame:
    filings = store.frame(rows, store.FILING_SCHEMA).unique("filing_id", keep="first", maintain_order=True)
    return store.assemble(store.frame(rows, store.PARSED_SCHEMA), filings, HIST)


def _again(df: pl.DataFrame, rows: list[dict]) -> pl.DataFrame:
    filings = store.frame(rows, store.FILING_SCHEMA).unique("filing_id", keep="first", maintain_order=True)
    return store.assemble(build.facts_to_parsed(df), filings, HIST)


def _flagged(df: pl.DataFrame) -> set[str]:
    return set(df.filter(pl.col("flags").str.contains(scale.SCALE))["filing_id"].to_list())


@pytest.mark.parametrize("k", [1e-5, 0.01, 0.1, 10.0, 100.0, 1e5])
def test_whole_filing_slip_is_flagged_and_kept_as_filed(k):
    rows = _quarters()
    rows[2] |= _times(k)
    df = _assemble(rows)
    assert _flagged(df) == {"3"}
    assert df.filter(pl.col("filing_id") == "3")["total_income"].item() == pytest.approx(1e9 * k)


@pytest.mark.parametrize("k", [0.01, 0.1, 10.0, 100.0])
def test_real_jump_in_business_is_not_a_slip(k):
    rows = _quarters()
    rows[2] |= {f: Q[f] * k for f in MONEY if f != "paid_up_equity_capital"} | {"basic_eps": 10.0 * k}
    assert _flagged(_assemble(rows)) == set()


def test_bonus_issue_is_not_a_slip():
    rows = _quarters()
    for r in rows[2:]:
        r |= {"paid_up_equity_capital": 1e9, "basic_eps": 1.0}
    assert _flagged(_assemble(rows)) == set()


def test_capital_of_the_other_nature_outvotes_wrong_neighbours():
    cons = _quarters(first_id=11, nature="consolidated")
    for i in (0, 1, 3):
        cons[i] |= _times(0.01)
    assert _flagged(_assemble(_quarters() + cons)) == {"11", "12", "14"}


def test_capital_alone_off_by_a_power_of_ten():
    rows = _quarters()
    rows[2]["paid_up_equity_capital"] = 1e7
    assert _flagged(_assemble(rows)) == {"3"}


def test_impossible_capital_needs_no_neighbours_but_the_largest_real_one_passes():
    row = _quarters(1)[0]
    assert _flagged(_assemble([row | {"paid_up_equity_capital": 1.2e13, "basic_eps": 0.0}])) == {"1"}
    assert _flagged(_assemble([row | {"paid_up_equity_capital": 1000.0, "basic_eps": 0.0}])) == {"1"}
    idea = {"paid_up_equity_capital": 1.0834e12, "profit_after_tax": -6.6e10, "basic_eps": -0.61, "total_income": 1.1e11, "total_expenses": 1.7e11}
    assert _flagged(_assemble([row | idea])) == set()


def test_correction_marks_the_version_it_replaces():
    first = _quarters(1)[0]
    fixed = first | {"filing_id": "2", "broadcast_at": first["broadcast_at"] + timedelta(days=1), "is_revision": True}
    assert _flagged(_assemble([first | _times(0.01), fixed])) == {"1"}


def test_scale_flag_follows_the_evidence_and_never_the_stored_flag():
    rows = _quarters()
    rows[0] |= _times(0.01)
    early = _assemble(rows[:1])
    assert _flagged(early) == set()
    late = _assemble(rows)
    assert _flagged(late) == {"1"}
    assert late.filter(pl.col("filing_id") == "1").drop("flags").equals(early.drop("flags"))
    stale = early.with_columns(pl.lit(scale.SCALE).alias("flags"))
    assert _again(stale, rows[:1])["flags"].to_list() == [None]


def _bank(**kw) -> dict:
    return _quarters(1)[0] | BANK | kw


def test_small_ratios_are_nulled_and_named():
    row = _assemble([_bank(**SMALL)]).row(0, named=True)
    assert [row[f] for f in SMALL] == [None] * 4
    assert row["additional_tier1_ratio"] is None and row["gross_npa"] == 8e9
    assert row["flags"].split(",") == sorted(f"{store.RATIO_SMALL}:{f}" for f in [*SMALL, "additional_tier1_ratio"])


@pytest.mark.parametrize(
    "kw",
    [
        {},
        {"gross_npa": 2.4e9, "gross_npa_ratio": 0.006, "net_npa": 8e8, "net_npa_ratio": 0.0014},
        {"gross_npa": 1.2e9, "gross_npa_ratio": 0.003, "net_npa": 4e7, "net_npa_ratio": 0.0001},
        {"gross_npa": 1e11, "gross_npa_ratio": 0.25, "net_npa": 4e10, "net_npa_ratio": 0.10, "cet1_ratio": 0.0017, "return_on_assets": -0.0165, "profit_after_tax": -1.65e9},
        {"gross_npa": 1e11, "gross_npa_ratio": 0.25, "net_npa": 4e10, "net_npa_ratio": 0.10, "cet1_ratio": 0.0112},
    ],
    ids=["plain", "low npa", "very low npa", "failing bank", "failing bank, one profit"],
)
def test_true_ratios_are_kept(kw):
    row = _bank(**kw)
    out = _assemble([row]).row(0, named=True)
    assert out["flags"] is None and all(out[f] == row[f] for f in [*SMALL, "additional_tier1_ratio"])


def test_only_the_wrong_ratio_of_a_row_is_nulled():
    row = _assemble([_bank(cet1_ratio=0.0014)]).row(0, named=True)
    assert row["cet1_ratio"] is None and row["gross_npa_ratio"] == 0.02
    assert "gross" not in row["flags"]


def test_ratio_nulls_do_not_depend_on_other_filings():
    rows = [r | BANK for r in _quarters()]
    rows[1] |= SMALL
    cols = ["filing_id", *SMALL]
    both = _assemble(rows).filter(pl.col("filing_id") == "2").select(cols)
    assert both.equals(_assemble(rows[1:2]).select(cols))


def test_rebuild_from_stored_rows_changes_nothing():
    rows = _quarters() + [r | BANK | {"symbol": "BNK", "isin_xbrl": "INE000B01011"} for r in _quarters(first_id=21)]
    rows[2] |= _times(100.0)
    rows[6] |= SMALL
    df = _assemble(rows)
    again = _again(df, rows)
    assert again.equals(df) and df.height == len(rows)
    assert _flagged(df) == {"3"} and df["cet1_ratio"].null_count() == 6
