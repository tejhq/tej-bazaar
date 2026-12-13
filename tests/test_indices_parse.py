from datetime import date
from pathlib import Path

from pipeline.indices.catalog import canon_index
from pipeline.indices.parse_release import find_dates, parse_release
from pipeline.indices.releases import parse_release_index, select_equity

FIX = Path(__file__).parent / "fixtures" / "indices"


def _ev(name):
    return parse_release((FIX / name).read_text(), "", name.split(".")[0], date(2015, 2, 20))


def test_canon_index_maps_historical_names():
    assert canon_index("S&P CNX Nifty Index") == "NIFTY 50"
    assert canon_index("CNX Nifty Junior") == "NIFTY NEXT 50"
    assert canon_index("Bank Nifty Index") == "NIFTY BANK"
    assert canon_index("NIFTY50 Value 20") is None
    assert canon_index("Nifty100 Equal Weight") is None


def test_find_dates_variants():
    assert find_dates("effective from March 27, 2015 (close of March 26, 2015)") == [date(2015, 3, 27)]
    assert find_dates("w.e.f. April 27,2012") == [date(2012, 4, 27)]
    assert find_dates("w.e.f. 30-Aug-2021") == [date(2021, 8, 30)]
    assert find_dates("effective from Friday, March 27, 2020") == [date(2020, 3, 27)]


def test_table_release_sections_and_dates():
    ev = _ev("release_table.txt")
    got = {(e.index, e.action, e.symbol, e.effective) for e in ev}
    assert got == {
        ("NIFTY 50", "out", "DLF", date(2015, 3, 27)),
        ("NIFTY 50", "out", "JINDALSTEL", date(2015, 3, 27)),
        ("NIFTY 50", "in", "IDEA", date(2015, 3, 27)),
        ("NIFTY 50", "in", "YESBANK", date(2015, 3, 27)),
        ("NIFTY BANK", "out", "YESBANK", date(2015, 3, 27)),
        ("NIFTY BANK", "in", "BANDHANBNK", date(2015, 3, 27)),
        ("NIFTY NEXT 50", "out", "IDEA", date(2015, 4, 1)),
    }
    yes = next(e for e in ev if e.symbol == "YESBANK" and e.index == "NIFTY 50")
    assert "Earlier proposed" in yes.note
    assert yes.name == "Yes Bank Ltd"


def test_name_only_release():
    ev = _ev("release_names.txt")
    assert [(e.index, e.action, e.name, e.kind) for e in ev] == [
        ("NIFTY 50", "out", "Grasim Industries Ltd", "table-name"),
        ("NIFTY 50", "in", "Kotak Mahindra Bank Ltd", "table-name"),
    ]
    assert all(e.effective == date(2010, 4, 8) for e in ev)


def test_demerger_dummy_inclusion():
    ev = _ev("release_demerger_in.txt")
    assert {(e.index, e.symbol, e.name) for e in ev} == {
        (i, d, n)
        for i in ("NIFTY NEXT 50", "NIFTY 500")
        for d, n in (
            ("DUMMYVEDL1", "Vedanta Aluminium Metal Ltd"),
            ("DUMMYVEDL2", "Talwandi Sabo Power Ltd"),
            ("DUMMYVEDL4", "Vedanta Iron and Steel Ltd"),
        )
    }
    assert {e.effective for e in ev} == {date(2026, 4, 30)}


def test_demerger_exclusion_and_aliases():
    ev = _ev("release_demerger_out.txt")
    alias = {e.symbol: e.name for e in ev if e.action == "alias"}
    assert alias == {"DUMMYVEDL1": "VAML", "DUMMYVEDL2": "VEDPOWER", "DUMMYVEDL4": "VISL"}
    outs = {(e.index, e.symbol, e.effective) for e in ev if e.action == "out"}
    assert outs == {(i, s, date(2026, 6, 19)) for i in ("NIFTY NEXT 50", "NIFTY 500") for s in ("VEDPOWER", "VISL")}


def test_release_index_and_selection():
    rs = parse_release_index((FIX / "press-release.html").read_text())
    assert [r.stem for r in rs] == ["ind_prs02012009", "ind_prs24022010", "ind_prs20022015", "ind_prs04032015"]
    assert rs[2].url == "https://www.niftyindices.com/Press_Release/ind_prs20022015.pdf"
    assert [r.stem for r in select_equity(rs, date(2010, 1, 1))] == ["ind_prs24022010", "ind_prs20022015"]
