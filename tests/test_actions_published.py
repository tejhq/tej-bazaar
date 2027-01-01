from datetime import date

import polars as pl
import pytest
from typer.testing import CliRunner

from pipeline.actions.published import as_traded
from pipeline.actions.schema import ACTION_SCHEMA
from pipeline.symbol_history import SYMBOL_HISTORY_SCHEMA


def act(symbol, isin, ex, kind="dividend", cash=1.0, record=None, exchange="NSE", subject="Dividend - Re 1 Per Share"):
    return {"exchange": exchange, "symbol": symbol, "isin": isin, "company": symbol, "ex_date": ex, "record_date": record,
            "type": kind, "cash_amount": cash, "raw_subject": subject}


def frame(*rows):
    return pl.DataFrame(list(rows), schema=ACTION_SCHEMA)


def hist(*rows):
    return pl.DataFrame([(ex, i, s, a, b, 9) for ex, i, s, a, b in rows], schema=SYMBOL_HISTORY_SCHEMA, orient="row")


D = date
HISTORY = hist(
    ("NSE", "INE081A01012", "TATASTEEL", D(2012, 1, 2), D(2022, 7, 28)),
    ("NSE", "INE081A01020", "TATASTEEL", D(2022, 7, 29), D(2026, 12, 31)),
    ("NSE", "INE010B01027", "CADILAHC", D(2015, 10, 7), D(2022, 3, 4)),
    ("NSE", "INE010B01027", "ZYDUSLIFE", D(2022, 3, 7), D(2026, 12, 31)),
    ("NSE", "INE053F01010", "IRFC", D(2021, 1, 29), D(2026, 12, 31)),
    ("NSE", "INE224E01028", "GATECH", D(2023, 1, 2), D(2026, 12, 31)),
    ("NSE", "INE224E01036", "GATECHDVR", D(2023, 1, 2), D(2026, 12, 31)),
    ("NSE", "INF179KC1DA9", "HDFCNEXT50", D(2022, 8, 1), D(2026, 12, 31)),
    ("NSE", "INE001A01036", "HDFC", D(2010, 1, 4), D(2023, 7, 12)),
    ("NSE", "INE333B01013", "OLDNAME", D(2021, 1, 1), D(2021, 6, 30)),
    ("NSE", "INE333B01021", "NEWNAME", D(2025, 9, 1), D(2026, 12, 31)),
    ("BSE", "INE081A01020", "TATASTEEL", D(2024, 7, 8), D(2026, 12, 31)),
)


@pytest.mark.parametrize("symbol, isin, ex, want", [
    ("TATASTEEL", "INE081A01012", D(2023, 6, 22), ("TATASTEEL", "INE081A01020")),  # retired ISIN
    ("TATASTEEL", "INE081A01020", D(2022, 7, 28), ("TATASTEEL", "INE081A01012")),  # the split itself
    ("TATASTEEL", "INE081A01020", D(2022, 7, 29), ("TATASTEEL", "INE081A01012")),  # new ISIN on the ex date
    ("ZYDUSLIFE", "INE010B01027", D(2021, 7, 28), ("CADILAHC", "INE010B01027")),  # later name
    ("ZYDUSLIFE", "INE010B01027", D(2022, 3, 7), ("CADILAHC", "INE010B01027")),
    ("IRFC", "INE053F07520", D(2024, 8, 22), ("IRFC", "INE053F01010")),  # a bond's ISIN
    ("IRFC", None, D(2024, 8, 22), ("IRFC", "INE053F01010")),
    ("GATECHDVR", "INE224E01036", D(2024, 7, 16), ("GATECHDVR", "INE224E01036")),  # two classes
    ("GATECH", "INE224E01028", D(2024, 7, 16), ("GATECH", "INE224E01028")),
    ("HDFCPVTBAN", "INF179KC1DW3", D(2023, 2, 1), ("HDFCPVTBAN", "INF179KC1DW3")),  # another fund
    ("CADILAHC", "INE010B01027", D(2015, 10, 7), ("CADILAHC", "INE010B01027")),  # no earlier trade
    ("NEWNAME", "INE333B01013", D(2023, 9, 1), ("NEWNAME", "INE333B01013")),  # renamed while suspended
    ("UNTRADED", "INE333B01013", D(2023, 9, 1), ("UNTRADED", "INE333B01013")),
    ("OLDNAME", "INE333B01013", D(2026, 1, 5), ("NEWNAME", "INE333B01021")),  # filed under the older name
    ("NEWCO", "INE999Z01011", D(2024, 1, 1), ("NEWCO", "INE999Z01011")),
    ("HDFC", "INE001A01028", D(2010, 6, 30), ("HDFC", "INE001A01028")),  # filled-back ISIN not used
])
def test_symbol_and_isin_before_the_ex_date(symbol, isin, ex, want):
    out = as_traded(frame(act(symbol, isin, ex)), HISTORY)
    assert out.schema == pl.Schema(ACTION_SCHEMA)
    assert out.select("symbol", "isin").rows() == [want]


def test_exchanges_do_not_mix():
    out = as_traded(frame(act("TATASTEEL", "INE081A01020", D(2024, 1, 5), exchange="BSE")), HISTORY)
    assert out["isin"].to_list() == ["INE081A01020"]


def test_repeats_collapse_to_the_row_with_a_record_date():
    ex = D(2021, 7, 28)
    out = as_traded(frame(
        act("ZYDUSLIFE", "INE010B01027", ex),
        act("CADILAHC", "INE010B01027", ex, record=D(2021, 7, 29)),
        act("CADILAHC", "INE010B01027", ex, cash=2.0, subject="Special Dividend - Rs 2 Per Share"),
    ), HISTORY)
    assert out.select("symbol", "cash_amount", "record_date").rows() == [
        ("CADILAHC", 1.0, D(2021, 7, 29)), ("CADILAHC", 2.0, None)]


def test_command_leaves_the_source_alone(tmp_path):
    from pipeline.cli import app

    acts, hists, out = tmp_path / "actions", tmp_path / "h", tmp_path / "out"
    acts.mkdir(), hists.mkdir()
    frame(act("ZYDUSLIFE", "INE010B01027", D(2021, 7, 28))).write_parquet(acts / "nse_2021.parquet")
    before = (acts / "nse_2021.parquet").read_bytes()
    args = ["actions", "as-traded", "--actions-dir", str(acts), "--history-dir", str(hists)]
    assert CliRunner().invoke(app, [*args, "--out-dir", str(out)]).exit_code != 0
    HISTORY.filter(pl.col("exchange") == "NSE").write_parquet(hists / "nse.parquet")
    assert CliRunner().invoke(app, [*args, "--out-dir", str(acts)]).exit_code != 0
    assert CliRunner().invoke(app, [*args, "--out-dir", str(out)]).exit_code == 0
    assert pl.read_parquet(out / "nse_2021.parquet")["symbol"].to_list() == ["CADILAHC"]
    assert (acts / "nse_2021.parquet").read_bytes() == before
