from datetime import date
from pathlib import Path

import polars as pl
import pytest

from pipeline.hf_stage import StageError, stage_for_hf

CUT = date(2026, 11, 1)
OCT, NOV = date(2026, 10, 30), date(2026, 11, 2)


def _write(root: Path, rel: str, df: pl.DataFrame) -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(p)


def _seed(src: Path) -> None:
    _write(src, "metrics/nse_2026.parquet", pl.DataFrame({"date": [OCT, NOV], "x": [1, 2]}))
    _write(src, "metrics/nse_2025.parquet", pl.DataFrame({"date": [date(2025, 12, 31)], "x": [1]}))
    _write(src, "metrics/nse_latest.parquet", pl.DataFrame({"date": [date(2026, 11, 6)], "x": [1]}))
    _write(src, "universe/nse_liquid.parquet", pl.DataFrame({"rebalance_date": [date(2026, 10, 1), NOV], "s": ["A", "B"]}))
    _write(src, "actions/nse_2026.parquet", pl.DataFrame({"ex_date": [OCT, NOV], "type": ["split", "bonus"]}))
    _write(src, "actions/nse_2027.parquet", pl.DataFrame({"ex_date": [date(2027, 1, 5)], "type": ["dividend"]}))
    _write(src, "symbol_history/nse.parquet", pl.DataFrame({"valid_to": [NOV], "symbol": ["A"]}))


def _rows(dst: Path, rel: str, col: str = "date") -> list:
    return pl.read_parquet(dst / rel)[col].to_list()


def test_cuts_metrics_and_universe_at_month_start(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _seed(src)
    stage_for_hf(src, dst, CUT)
    assert _rows(dst, "metrics/nse_2026.parquet") == [OCT]
    assert pl.read_parquet(dst / "metrics/nse_2025.parquet").height == 1
    assert not (dst / "metrics/nse_latest.parquet").exists()
    assert _rows(dst, "universe/nse_liquid.parquet", "s") == ["A"]
    assert pl.read_parquet(src / "metrics/nse_2026.parquet").height == 2
    assert (src / "metrics/nse_latest.parquet").exists()


def test_actions_cut_by_ex_date(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _seed(src)
    _, removed = stage_for_hf(src, dst, CUT)
    assert _rows(dst, "actions/nse_2026.parquet", "ex_date") == [OCT]
    assert not (dst / "actions/nse_2027.parquet").exists()
    assert "actions/nse_2027.parquet" in removed


def test_symbol_history_untouched(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _seed(src)
    stage_for_hf(src, dst, CUT)
    assert _rows(dst, "symbol_history/nse.parquet", "valid_to") == [NOV]


@pytest.mark.parametrize("ex", ["nse", "bse"])
def test_raw_price_rollups(tmp_path: Path, ex: str):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, f"{ex}/year=2025/{ex}_2025.parquet", pl.DataFrame({"date": [date(2025, 6, 2)], "close": [1.0]}))
    _write(src, f"{ex}/year=2026/{ex}_2026.parquet", pl.DataFrame({"date": [OCT, NOV], "close": [1.0, 2.0]}))
    files, removed = stage_for_hf(src, dst, CUT)
    assert _rows(dst, f"{ex}/year=2026/{ex}_2026.parquet") == [OCT]
    assert _rows(dst, f"{ex}/year=2025/{ex}_2025.parquet") == [date(2025, 6, 2)]
    assert len(files) == 2 and removed == []


def test_adjusted_prices(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, "prices_adjusted/nse_2026.parquet", pl.DataFrame({"date": [OCT, NOV], "adj_close": [1.0, 2.0]}))
    stage_for_hf(src, dst, CUT)
    assert _rows(dst, "prices_adjusted/nse_2026.parquet") == [OCT]


@pytest.mark.parametrize("ex", ["nse", "bse"])
def test_delivery(tmp_path: Path, ex: str):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, f"delivery/{ex}/year=2026/{ex}_2026.parquet", pl.DataFrame({"date": [OCT, NOV], "delivery_qty": [1, 2]}))
    stage_for_hf(src, dst, CUT)
    assert _rows(dst, f"delivery/{ex}/year=2026/{ex}_2026.parquet") == [OCT]


def test_new_year_drops_current_year_file(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, "nse/year=2026/nse_2026.parquet", pl.DataFrame({"date": [date(2026, 12, 31)]}))
    _write(src, "nse/year=2027/nse_2027.parquet", pl.DataFrame({"date": [date(2027, 1, 4)]}))
    _, removed = stage_for_hf(src, dst, date(2027, 1, 1))
    assert removed == ["nse/year=2027/nse_2027.parquet"]
    assert not (dst / "nse/year=2027").joinpath("nse_2027.parquet").exists()
    assert pl.read_parquet(dst / "nse/year=2026/nse_2026.parquet").height == 1


def test_datetime_column(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    df = pl.DataFrame({"date": [OCT, NOV]}).with_columns(pl.col("date").cast(pl.Datetime("us")))
    _write(src, "nse/year=2026/nse_2026.parquet", df)
    stage_for_hf(src, dst, CUT)
    assert pl.read_parquet(dst / "nse/year=2026/nse_2026.parquet").height == 1


def test_unknown_tree_fails(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, "fo/nse_2026.parquet", pl.DataFrame({"date": [OCT]}))
    with pytest.raises(StageError):
        stage_for_hf(src, dst, CUT)


def test_missing_date_column_fails(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _write(src, "actions/nse_2026.parquet", pl.DataFrame({"date": [OCT]}))
    with pytest.raises(StageError):
        stage_for_hf(src, dst, CUT)


def test_restage_replaces_dst(tmp_path: Path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    _seed(src)
    _write(dst, "metrics/stale.parquet", pl.DataFrame({"date": [OCT]}))
    stage_for_hf(src, dst, CUT)
    assert not (dst / "metrics/stale.parquet").exists()


def test_hf_cutoff_is_first_of_previous_month():
    from pipeline.hf_stage import hf_cutoff

    assert hf_cutoff(date(2026, 12, 13)) == date(2026, 11, 1)
    assert hf_cutoff(date(2026, 12, 1)) == date(2026, 11, 1)
    assert hf_cutoff(date(2026, 12, 31)) == date(2026, 11, 1)
    assert hf_cutoff(date(2027, 1, 4)) == date(2026, 12, 1)
    assert hf_cutoff(date(2027, 2, 2)) == date(2027, 1, 1)
    assert hf_cutoff(date(2027, 3, 1)) == date(2027, 2, 1)
