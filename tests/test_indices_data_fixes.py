from datetime import date
from pathlib import Path

import polars as pl

from pipeline.indices.build import trading_issues
from pipeline.indices.catalog import BY_NAME
from pipeline.indices.fixes import apply_identity_fixes, load_fixes
from pipeline.indices.identity import Resolver
from pipeline.indices.parse_release import parse_release
from pipeline.indices.reconstruct import Event, Member, walk
from pipeline.indices.snapshot import parse_constituents
from pipeline.indices.wayback import classify

D = date
HEAD = "kind,index,action,symbol,name,isin,release,effective,new_effective,note\n"


def _resolver(rows=()) -> Resolver:
    return Resolver.from_symbol_history(
        pl.DataFrame(list(rows), orient="row", schema={"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date})
    )


def test_unknown_bare_heading_ends_section():
    text = """
The Index Maintenance Sub-Committee has decided to make the following changes effective from September 17, 2010:

S&P CNX 500 Index
The following company is being excluded:
 Sr. No. Company Name                           Symbol
   1     Pantaloon Retail (India) Ltd.          PANTALOONR
The following company is being included:
 Sr. No. Company Name                           Symbol
   1     Jaypee Infratech Ltd.                  JPINFRATEC

CNX Midcap Index
The following company is being excluded:
 Sr. No. Company Name                           Symbol
   1     Pantaloon Retail (India) Ltd.          PANTALOONR
The following company is being included:
 Sr. No. Company Name                           Symbol
   1     Sun TV Network Ltd.                    SUNTV

CNX FMCG Index
The following company is being included:
 Sr. No. Company Name            Symbol
   1     United Breweries Ltd.   UBL
"""
    got = [(e.index, e.action, e.symbol) for e in parse_release(text, "", "r", D(2010, 9, 16))]
    assert got == [("NIFTY 500", "out", "PANTALOONR"), ("NIFTY 500", "in", "JPINFRATEC"), ("NIFTY FMCG", "in", "UBL")]


def test_rows_with_their_own_effective_date():
    text = """
The Index Maintenance Sub-Committee has decided to make the following changes as per the effective dates given below:
1) S&P CNX 500 Index
The following companies are being excluded:
 Sr. No.                Company Name                      Symbol           Effective Date
    1      Zuari Industries Limited                    ZUARIAGRO           April 9, 2012
    2      Alfa Laval (India) Limited                  ALFALAVAL           April 12, 2012
The following companies are being included:
 Sr. No.               Company Name                        Symbol          Effective Date
    1      United Breweries (Holdings) Limited         UBHOLDINGS          April 9, 2012
    2      J. Kumar Infraprojects Limited              JKIL                April 12, 2012
"""
    got = {(e.action, e.symbol, e.effective) for e in parse_release(text, "", "r", D(2012, 4, 4))}
    assert got == {
        ("out", "ZUARIAGRO", D(2012, 4, 9)),
        ("out", "ALFALAVAL", D(2012, 4, 12)),
        ("in", "UBHOLDINGS", D(2012, 4, 9)),
        ("in", "JKIL", D(2012, 4, 12)),
    }


def test_long_heading_naming_one_index():
    text = """
These changes shall become effective from December 31, 2024.

B. Revision in criteria and replacements in Nifty Energy index:

The following companies are being included:

 Sr. No.                     Company Name                                  Symbol
    1      ABB India Ltd.                                            ABB
    2      GAIL (India) Ltd.                                         GAIL
"""
    got = [(e.index, e.action, e.symbol, e.effective) for e in parse_release(text, "", "r", D(2024, 12, 11))]
    assert got == [("NIFTY ENERGY", "in", "ABB", D(2024, 12, 31)), ("NIFTY ENERGY", "in", "GAIL", D(2024, 12, 31))]


def test_identity_fixes_give_isin_and_symbol(tmp_path: Path):
    p = tmp_path / "fixes.csv"
    p.write_text(
        HEAD
        + "symbol,,,KIRLOSOIL,,INE250A01021,,,2010-06-23,old KOEL\n"
        + "name,,,HOPFL,House of Pearl Fashions Ltd,INE940H01014,,,,capture\n"
    )
    res = _resolver([("INE146L01010", "KIRLOSOIL", D(2010, 12, 24), D(2026, 12, 11))])
    apply_identity_fixes(res, load_fixes(p))
    assert res.symbol("KIRLOSOIL", D(2010, 4, 14)) == "INE250A01021"
    assert res.symbol("KIRLOSOIL", D(2011, 1, 3)) == "INE146L01010"
    assert res.name("House of Pearl Fashions Ltd", D(2011, 3, 24)) == "INE940H01"
    assert res.symbol_on("INE940H01", D(2011, 3, 24)) == ("INE940H01014", "HOPFL")


def test_name_fixed_member_keeps_symbol_through_walk(tmp_path: Path):
    p = tmp_path / "fixes.csv"
    p.write_text(HEAD + "name,,,HOPFL,House of Pearl Fashions Ltd,INE940H01014,,,,capture\n")
    res = _resolver()
    apply_identity_fixes(res, load_fixes(p))
    ev = [Event(D(2011, 3, 25), "NIFTY 500", "out", None, None, "", "House of Pearl Fashions Ltd", "r")]
    tl = walk("NIFTY 500", D(2012, 1, 1), {"INE000X01": Member("INE000X01010", "X", "")}, ev, D(2010, 1, 1), res)
    assert not tl.unresolved and not tl.violations
    assert tl.at(D(2010, 6, 1))["INE940H01"].symbol == "HOPFL"
    assert "INE940H01" not in tl.at(D(2011, 3, 25))


def test_fixed_identity_counts_as_trading():
    res = _resolver([("INE747B01016", "NEXTMEDIA", D(2011, 6, 15), D(2026, 12, 11))])
    row = {"isin_key": "INE747B01", "symbol": "MID-DAY", "valid_from": D(2010, 1, 1), "valid_to": D(2011, 1, 19)}
    assert trading_issues([row], res, D(2026, 12, 13))
    res.fix_symbol("MID-DAY", "INE747B01016", D(1990, 1, 1), D(2011, 6, 14))
    assert trading_issues([row], res, D(2026, 12, 13)) == []


def test_dummy_rows_skipped_for_validation_only():
    body = b"Company Name,Industry,Symbol,Series,ISIN Code\nA Ltd.,X,A,EQ,INE001A01018\nDummy,X,DUMMYHEG,EQ,DUM545A01024\n"
    assert [r["symbol"] for r in parse_constituents(body, skip_dummies=True)] == ["A"]
    try:
        parse_constituents(body)
    except ValueError:
        pass
    else:
        raise AssertionError("strict parse must reject a pseudo ISIN")


def test_old_junior_list_url_and_launch_dates():
    assert classify("http://nseindia.com/content/indices/ind_jrniftylist.csv") == "NIFTY NEXT 50"
    assert BY_NAME["NIFTY AUTO"].launched == D(2011, 7, 12)
    assert BY_NAME["NIFTY FINANCIAL SERVICES"].launched == D(2011, 9, 7)
    assert BY_NAME["NIFTY PRIVATE BANK"].launched == D(2016, 1, 5)
    assert BY_NAME["NIFTY IT"].launched is None


def test_symbol_after_single_space_in_symbol_table():
    text = """
These changes shall become effective from September 27, 2013.

(2)    CNX Nifty Junior Index

The following companies are being included:

  Sr. No. Company Name                                Symbol
     1    Mahindra & Mahindra Financial Services Ltd. M&MFIN
     2    Oil India Ltd.                              OIL
"""
    got = [(e.index, e.symbol) for e in parse_release(text, "", "r", D(2013, 8, 27))]
    assert got == [("NIFTY NEXT 50", "M&MFIN"), ("NIFTY NEXT 50", "OIL")]


def test_validate_pairs_dummy_rows_with_extras(tmp_path: Path):
    from pipeline.indices.build import validate
    from pipeline.indices.reconstruct import Timeline

    p = tmp_path / "20260502000000.csv"
    p.write_bytes(b"Company Name,Industry,Symbol,Series,ISIN Code\nA Ltd.,X,A,EQ,INE001A01018\nDummy,X,DUMMYV,EQ,DU1205A01025\n")
    st = {"INE001A01": Member("INE001A01018", "A", ""), "INE002A01": Member("INE002A01016", "V2", "")}
    tl = Timeline("NIFTY 500", D(2010, 1, 1), [(D(2010, 1, 1), st)])
    (row,) = validate("NIFTY 500", tl, [(D(2026, 5, 2), p)], {})
    assert (row["matched"], row["expected"]) == (2, 2)
    assert "1 DUMMY rows" in row["note"]
