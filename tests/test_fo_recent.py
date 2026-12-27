from datetime import date

import polars as pl

from pipeline.fo_recent import GREEKS, fo_recent, is_current

DAYS = [date(2026, 12, d) for d in (17, 18, 21, 22, 23, 24)]


def _rows() -> pl.DataFrame:
    opt = [
        {"date": d, "instrument": "OPTIDX", "symbol": s, "expiry": date(2026, 12, 29), "strike": 100.0, "option_type": t}
        for d in DAYS for s in ("NIFTY", "BANKNIFTY") for t in ("PE", "CE")
    ]
    fut = [{"date": d, "instrument": "FUTIDX", "symbol": "NIFTY", "expiry": date(2026, 12, 29), "strike": None, "option_type": None} for d in DAYS]
    return pl.DataFrame(opt + fut, schema_overrides={"strike": pl.Float64, "option_type": pl.String})


def test_keeps_last_sessions_with_greeks():
    rows = _rows()
    greeks = rows.filter(pl.col("option_type") == "CE").with_columns([pl.lit(0.1).alias(g) for g in GREEKS])
    out = fo_recent(rows.lazy(), greeks)
    assert out["date"].unique().sort().to_list() == DAYS[1:]
    assert out.height == 5 * 5
    assert out["symbol"].is_sorted()
    assert out.filter(pl.col("option_type") == "CE")["iv"].null_count() == 0
    assert out.filter(pl.col("option_type") == "PE")["iv"].null_count() == 10
    assert out.filter(pl.col("instrument") == "FUTIDX").height == 5


def test_old_years_do_not_replace_the_file():
    assert is_current(2026, date(2026, 12, 28))
    assert is_current(2026, date(2027, 1, 2))
    assert not is_current(2026, date(2027, 1, 12))
    assert not is_current(2018, date(2026, 12, 28))
