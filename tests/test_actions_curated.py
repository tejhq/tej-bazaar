from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest
from typer.testing import CliRunner

from pipeline.actions import CorporateAction, compute_action_factors_with_audit, to_polars
from pipeline.actions.audit import Jump
from pipeline.actions.curated import CURATED_NOTE, load_curated, with_price_basis
from pipeline.actions.derive import DERIVED_NOTE, derive_splits
from pipeline.actions.parse import parse_nse_record
from pipeline.cli import app

ADANI = date(2015, 6, 3)


def _row(symbol: str, ex: date, kind: str, subject: str, **kw) -> CorporateAction:
    return CorporateAction(
        exchange=kw.pop("exchange", "NSE"), symbol=symbol, isin=kw.pop("isin", None), company=symbol,
        ex_date=ex, record_date=None, type=kind, raw_subject=subject, **kw,
    )


def test_every_listed_event_is_usable():
    events = load_curated()
    assert len(events) > 80
    for (symbol, ex), c in events.items():
        assert symbol and date(2010, 1, 1) <= ex
        assert c.source.startswith("https://")
        assert c.basis in ("", "open", "close")
        if c.type == "split":
            assert c.face_value_from > c.face_value_to > 0
        else:
            assert c.type == "demerger" and c.new_company and c.face_value_from is None


def test_parse_types_a_listed_scheme_as_a_demerger_and_keeps_the_text():
    rec = {"symbol": "ADANIENT", "series": "EQ", "subject": "Scheme Of Arrangement", "exDate": "03-Jun-2015"}
    [a] = parse_nse_record(rec)
    assert (a.type, a.raw_subject) == ("demerger", "Scheme Of Arrangement")
    [b] = parse_nse_record(rec | {"exDate": "04-Jun-2015"})
    assert b.type == "other"


def test_parse_keeps_the_dividend_filed_on_the_same_line():
    rows = parse_nse_record({
        "symbol": "WEIZMANIND", "series": "EQ", "exDate": "08-Dec-2010",
        "subject": "Dividend Re.0.50 Per Share And Scheme Of Arrangement",
    })
    assert [(a.type, a.cash_amount) for a in rows] == [("dividend", 0.5), ("demerger", None)]


def _reparse(folder: Path) -> None:
    r = CliRunner().invoke(app, ["actions", "reparse", "--actions-dir", str(folder)])
    assert r.exit_code == 0, r.output


def test_reparse_applies_the_list_once(tmp_path: Path):
    fv = {"face_value_from": 10.0, "face_value_to": 1.0}
    files = {
        "nse_2010": [_row("WEIZMANIND", date(2010, 12, 8), "dividend", "Dividend Re.0.50 Per Share And Scheme Of Arrangement", cash_amount=0.5)],
        "nse_2016": [
            _row("FELDVR", date(2016, 5, 11), "other", "Scheme Of Arrangement"),
            _row("FRLDVR", date(2016, 5, 11), "split", f"{DERIVED_NOTE}: 130.04 to 13.75", **fv),
            _row("OTHER", date(2016, 5, 11), "split", f"{DERIVED_NOTE}: 100 to 10", **fv),
        ],
        "nse_2020": [_row("X", date(2020, 1, 2), "other", "Scheme Of Arrangement")],
        "bse_2015": [_row("ADANIENT", ADANI, "other", "Scheme Of Arrangement", exchange="BSE")],
    }
    for stem, rows in files.items():
        to_polars(rows).write_parquet(tmp_path / f"{stem}.parquet")
    _reparse(tmp_path)
    got = {s: pl.read_parquet(tmp_path / f"{s}.parquet") for s in files}

    assert got["nse_2010"].select("type", "cash_amount").rows() == [("dividend", 0.5), ("demerger", None)]
    assert got["nse_2016"].select("symbol", "type").rows() == [("FELDVR", "demerger"), ("OTHER", "split")]
    assert got["bse_2015"]["type"].to_list() == ["other"]
    added = got["nse_2020"].filter(pl.col("raw_subject").str.starts_with(CURATED_NOTE)).sort("symbol")
    assert added.select("symbol", "type", "face_value_from", "face_value_to").rows() == [
        ("AXISGOLD", "split", 100.0, 1.0), ("AXISNIFTY", "split", 100.0, 10.0),
    ]

    filled = got["nse_2020"].with_columns(isin=pl.coalesce("isin", pl.lit("INF000000001")))
    filled.write_parquet(tmp_path / "nse_2020.parquet")
    _reparse(tmp_path)
    assert pl.read_parquet(tmp_path / "nse_2020.parquet").equals(filled)
    for s in ("nse_2010", "nse_2016", "bse_2015"):
        assert pl.read_parquet(tmp_path / f"{s}.parquet").equals(got[s])


def test_a_bonus_filed_under_another_company_moves_to_the_one_that_issued_it(tmp_path: Path):
    ex = date(2021, 8, 5)
    rec = {"symbol": "DVL", "isin": "INE477B01010", "comp": "Dhunseri Ventures Limited", "series": "EQ", "exDate": "05-Aug-2021"}
    [bonus] = parse_nse_record(rec | {"subject": "Bonus 1:2"})
    [dividend] = parse_nse_record(rec | {"subject": "Annual General Meeting/Dividend - Rs 2.50 Per Share"})
    assert (bonus.symbol, bonus.isin, bonus.ratio_num, bonus.ratio_den) == ("DTIL", "INE341R01014", 1, 2)
    assert dividend.symbol == "DVL"

    path = tmp_path / "nse_2021.parquet"
    stored = [_row("DVL", ex, "bonus", "Bonus 1:2", isin="INE477B01010", ratio_num=1, ratio_den=2),
              _row("DVL", date(2021, 8, 6), "bonus", "Bonus 1:2", isin="INE477B01010", ratio_num=1, ratio_den=2)]
    to_polars(stored).write_parquet(path)
    for _ in range(2):
        _reparse(tmp_path)
        got = pl.read_parquet(path).filter(pl.col("type") == "bonus")
        assert got.select("symbol", "isin").rows() == [("DTIL", "INE341R01014"), ("DVL", "INE477B01010")]


def test_derive_leaves_listed_dates_alone():
    def jump(symbol):
        return Jump(symbol=symbol, prev_date=date(2016, 5, 10), date=date(2016, 5, 11), prev_close=130.0, close=13.0, ratio=0.1, cause="no action")

    assert [a.symbol for a in derive_splits([jump("FRLDVR"), jump("SOMEETF")])] == ["SOMEETF"]


def _prices(isin: str, ex: date, prev: float, open_: float, close: float) -> pl.DataFrame:
    rows = [(isin, ex - timedelta(days=n), prev * (1 + 0.001 * (-1) ** n), prev) for n in range(40, 0, -1)]
    return pl.DataFrame([*rows, (isin, ex, open_, close)], schema=["isin", "date", "open", "close"], orient="row")


@pytest.mark.parametrize(
    ("symbol", "ex", "prices", "factor", "method"),
    [
        ("ADANIENT", ADANI, (637.0, 573.3, 109.75), 109.75 / 637.0, "ex_close"),
        ("SINTEX", date(2017, 5, 25), (104.1, 17.9, 25.85), 17.9 / 104.1, "ex_open"),
        ("CGPOWER", date(2016, 3, 15), (155.3, 53.0, 44.0), 53.0 / 155.3, "ex_open"),
        ("UNLISTED", ADANI, (637.0, 573.3, 109.75), 1.0, "ex_open"),
    ],
)
def test_price_basis(symbol, ex, prices, factor, method):
    acts = with_price_basis(to_polars([_row(symbol, ex, "demerger", "Scheme Of Arrangement", isin="INE1")]))
    factors, audit = compute_action_factors_with_audit(acts, _prices("INE1", ex, *prices))
    assert factors["factor"].to_list() == [pytest.approx(factor)]
    assert audit["method"].to_list() == [method]


def test_a_row_under_a_later_symbol_moves_to_the_series_that_traded():
    acts = to_polars([
        _row("NEXTMEDIA", date(2011, 1, 20), "demerger", "Scheme Of Arrangement", isin="INE747B01016"),
        _row("NEXTMEDIA", date(2012, 1, 20), "dividend", "Dividend", isin="INE747B01016"),
    ])
    out = with_price_basis(acts)
    assert out.select("symbol", "filed_symbol", "isin").rows() == [
        ("MID-DAY", "NEXTMEDIA", None), ("NEXTMEDIA", "NEXTMEDIA", "INE747B01016"),
    ]
