from datetime import date

import polars as pl

from pipeline.fo_recent import GREEKS, fo_recent, is_current, write_fo_futures, write_fo_months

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


def test_month_files_hold_every_contract_once(tmp_path, monkeypatch):
    monkeypatch.setattr("pipeline.fo_recent.BATCH_ROWS", 1)
    rows = pl.concat([_rows(), _rows().with_columns(pl.col("date").dt.offset_by("-1mo"))])
    greeks = rows.filter(pl.col("option_type") == "CE").with_columns([pl.lit(0.1).alias(g) for g in GREEKS])
    assert write_fo_months(rows.lazy(), greeks.lazy(), tmp_path) == 4
    files = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*.parquet"))
    assert files == [f"2026-{m}/{s}.parquet" for m in (11, 12) for s in ("BANKNIFTY", "NIFTY")]
    out = pl.concat([pl.read_parquet(tmp_path / f) for f in files])
    assert out.select(rows.columns).sort(rows.columns).equals(rows.sort(rows.columns))
    assert out["iv"].count() == greeks.height
    assert pl.read_parquet(tmp_path / files[-1])["date"].is_sorted()


def test_futures_file_holds_only_futures(tmp_path):
    path = tmp_path / "fo_futures" / "nse_2026.parquet"
    assert write_fo_futures(_rows().lazy(), path) == len(DAYS)
    out = pl.read_parquet(path)
    assert out["instrument"].unique().to_list() == ["FUTIDX"]
    assert out["date"].to_list() == DAYS
