import shutil
from datetime import date
from pathlib import Path

import polars as pl

from pipeline.indices.build import build, supersede
from pipeline.indices.identity import Resolver, norm_name
from pipeline.indices.parse_release import ReleaseEvent
from pipeline.indices.reconstruct import (
    Event,
    Member,
    composite_extras,
    intervals,
    split_symbols,
    union_rows,
    walk,
)
from pipeline.indices.snapshot import SnapshotResult, isin_key, write_snapshot

FIX = Path(__file__).parent / "fixtures" / "indices"
D = date


def hist(rows):
    return pl.DataFrame(
        [{"isin": i, "symbol": s, "valid_from": a, "valid_to": b} for s, i, a, b in rows],
        schema={"isin": pl.Utf8, "symbol": pl.Utf8, "valid_from": pl.Date, "valid_to": pl.Date},
    )


H = hist([
    ("AAA", "INE001A01011", D(2010, 1, 4), D(2026, 12, 11)),
    ("BBB", "INE002A01011", D(2010, 1, 4), D(2026, 12, 11)),
    ("CCC", "INE003A01011", D(2010, 1, 4), D(2018, 5, 1)),
    ("CCCNEW", "INE003A01029", D(2018, 5, 2), D(2026, 12, 11)),
    ("DDD", "INE004A01011", D(2010, 1, 4), D(2026, 12, 11)),
])


def ev(eff, action, sym="", key=None, name="", src="release:x.pdf", index="NIFTY 50"):
    isin = f"{key}011" if key else None
    return Event(eff, index, action, key, isin, sym, name, src)


def test_norm_name():
    assert norm_name("Larsen & Toubro Ltd.") == "larsen toubro"
    assert norm_name("Cholamandalam Investment & Fin. Co. Ltd.") == norm_name("Cholamandalam Investment and Finance Company Ltd")


def test_resolver_symbol_and_names():
    r = Resolver.from_symbol_history(H)
    assert r.symbol("CCC", D(2015, 1, 1)) == "INE003A01011"
    assert r.symbol("CCCNEW", D(2018, 4, 25)) == "INE003A01029"
    assert r.symbol("NOPE", D(2015, 1, 1)) is None
    r.add_name("Charlie Chemicals Ltd.", "INE003A01")
    r.add_name("Delta Drugs Ltd.", "INE004A01")
    assert r.name("Charlie Chemicals Limited", D(2015, 1, 1)) == "INE003A01"
    assert r.name("Charlie Chemical Ltd", D(2015, 1, 1), {"INE003A01", "INE001A01"}) == "INE003A01"
    assert r.name("Unknown Corp", D(2015, 1, 1), {"INE003A01"}) is None


def test_walk_back_intervals_and_violations():
    r = Resolver.from_symbol_history(H)
    r.add_name("Delta Drugs Ltd.", "INE004A01")
    anchor = {k: Member(f"{k}011", s, "") for k, s in (("INE001A01", "AAA"), ("INE002A01", "BBB"), ("INE003A01", "CCCNEW"))}
    events = [
        ev(D(2015, 6, 1), "in", "CCC", "INE003A01"),
        ev(D(2015, 6, 1), "out", name="Delta Drugs Ltd"),
        ev(D(2012, 1, 2), "in", "ZZZ", "INE009A01"),
    ]
    tl = walk("NIFTY 50", D(2026, 12, 13), anchor, events, D(2010, 1, 1), r)
    assert set(tl.at(D(2014, 1, 1))) == {"INE001A01", "INE002A01", "INE004A01"}
    assert set(tl.at(D(2016, 1, 1))) == {"INE001A01", "INE002A01", "INE003A01"}
    assert tl.at(D(2009, 1, 1)) == {}
    assert tl.violations == ["2012-01-02 undo-in of non-member ZZZ (release:x.pdf)"]
    rows = {r_["isin_key"]: r_ for r_ in intervals(tl, "snapshot:2026-12-13")}
    assert rows["INE004A01"]["valid_to"] == D(2015, 5, 31)
    assert rows["INE003A01"]["valid_from"] == D(2015, 6, 1) and rows["INE003A01"]["source"] == "release:x.pdf"
    assert rows["INE001A01"]["source"] == "snapshot:2026-12-13" and rows["INE001A01"]["valid_to"] is None
    split = [x for x in split_symbols(list(rows.values()), r, D(2026, 12, 13)) if x["isin_key"] == "INE003A01"]
    assert [(x["symbol"], x["isin"], x["valid_from"], x["valid_to"]) for x in split] == [
        ("CCC", "INE003A01011", D(2015, 6, 1), D(2018, 5, 1)),
        ("CCCNEW", "INE003A01029", D(2018, 5, 2), None),
    ]


def test_forward_events_extend_timeline():
    r = Resolver.from_symbol_history(H)
    anchor = {"INE001A01": Member("INE001A01011", "AAA", "")}
    fwd = [ev(D(2027, 1, 5), "out", "AAA", "INE001A01", src="snapshot:2027-01-05"), ev(D(2027, 1, 5), "in", "BBB", "INE002A01", src="snapshot:2027-01-05")]
    tl = walk("NIFTY 50", D(2026, 12, 13), anchor, [], D(2026, 1, 1), r, fwd)
    assert set(tl.at(D(2027, 1, 6))) == {"INE002A01"}
    rows = {x["isin_key"]: x for x in intervals(tl, "snapshot:2026-12-13")}
    assert rows["INE001A01"]["valid_to"] == D(2027, 1, 4)
    assert rows["INE002A01"]["source"] == "snapshot:2027-01-05"


def test_union_rows_merges_moves_between_parts():
    a = [{"index": "NIFTY 50", "isin_key": "K1", "isin": "K1x", "symbol": "S", "valid_from": D(2015, 1, 1), "valid_to": None, "source": "release:b.pdf"}]
    b = [{"index": "NIFTY NEXT 50", "isin_key": "K1", "isin": "K1x", "symbol": "S", "valid_from": D(2012, 1, 1), "valid_to": D(2014, 12, 31), "source": "release:a.pdf"},
         {"index": "NIFTY NEXT 50", "isin_key": "K2", "isin": "K2x", "symbol": "T", "valid_from": D(2012, 1, 1), "valid_to": D(2013, 1, 1), "source": "release:a.pdf"}]
    u = sorted(union_rows("NIFTY 100", [a, b]), key=lambda r: r["isin_key"])
    assert [(r["isin_key"], r["valid_from"], r["valid_to"], r["index"]) for r in u] == [
        ("K1", D(2012, 1, 1), None, "NIFTY 100"),
        ("K2", D(2012, 1, 1), D(2013, 1, 1), "NIFTY 100"),
    ]


def _row(index, key, sym, a, b):
    return {"index": index, "isin_key": key, "isin": f"{key}011", "symbol": sym, "valid_from": a, "valid_to": b, "source": "release:a.pdf"}


def _on(rows, d):
    return {r["symbol"] for r in rows if r["valid_from"] <= d and (r["valid_to"] is None or r["valid_to"] >= d)}


def test_swap_between_parts_is_no_composite_change():
    n50 = [_row("NIFTY 50", f"INE1{k:02d}A01", f"F{k}", D(2010, 1, 1), None) for k in range(49)]
    n50 += [_row("NIFTY 50", "INE200A01", "OLD50", D(2010, 1, 1), D(2025, 9, 29)), _row("NIFTY 50", "INE201A01", "NEW50", D(2025, 9, 30), None)]
    nn50 = [_row("NIFTY NEXT 50", f"INE3{k:02d}A01", f"J{k}", D(2010, 1, 1), None) for k in range(49)]
    nn50 += [_row("NIFTY NEXT 50", "INE201A01", "NEW50", D(2010, 1, 1), D(2025, 9, 29)), _row("NIFTY NEXT 50", "INE200A01", "OLD50", D(2025, 9, 30), None)]
    parts = union_rows("NIFTY 100", [n50, nn50])
    own = [ev(D(2025, 9, 30), "out", "OLD50", "INE200A01", index="NIFTY 100"), ev(D(2025, 9, 30), "in", "NEW50", "INE201A01", index="NIFTY 100")]
    r = Resolver.from_symbol_history(H)
    rows = union_rows("NIFTY 100", [parts, composite_extras("NIFTY 100", parts, own, set(), r)])
    for d in (D(2025, 9, 29), D(2025, 9, 30), D(2026, 1, 1)):
        assert len(_on(rows, d)) == 100 and {"OLD50", "NEW50"} <= _on(rows, d)
    assert [(x["valid_from"], x["valid_to"]) for x in rows if x["symbol"] in ("OLD50", "NEW50")] == [(D(2010, 1, 1), None)] * 2


def test_composite_keeps_a_member_outside_its_parts():
    n50 = [_row("NIFTY 50", f"INE1{k:02d}A01", f"F{k}", D(2010, 1, 1), None) for k in range(50)]
    n50.append(_row("NIFTY 50", "INE900A01", "DVR", D(2016, 4, 1), D(2017, 9, 28)))
    nn50 = [_row("NIFTY NEXT 50", f"INE3{k:02d}A01", f"J{k}", D(2010, 1, 1), None) for k in range(50)]
    parts = union_rows("NIFTY 100", [n50, nn50])
    own = [
        ev(D(2016, 4, 1), "in", "DVR", "INE900A01", index="NIFTY 100"),
        ev(D(2020, 6, 26), "out", "DVR", "INE900A01", index="NIFTY 100"),
        ev(D(2023, 9, 29), "in", "DVR", "INE900A01", index="NIFTY 100"),
        ev(D(2024, 8, 30), "out", "DVR", "INE900A01", index="NIFTY 100"),
        ev(D(2021, 1, 1), "in", "GONE", "INE901A01", index="NIFTY 100"),
    ]
    r = Resolver.from_symbol_history(H)
    extra = composite_extras("NIFTY 100", parts, own, set(), r)
    assert [(x["valid_from"], x["valid_to"]) for x in extra] == [(D(2016, 4, 1), D(2020, 6, 25)), (D(2023, 9, 29), D(2024, 8, 29))]
    rows = union_rows("NIFTY 100", [parts, extra])
    assert [(x["valid_from"], x["valid_to"]) for x in rows if x["symbol"] == "DVR"] == [(D(2016, 4, 1), D(2020, 6, 25)), (D(2023, 9, 29), D(2024, 8, 29))]
    assert len(_on(rows, D(2018, 1, 1))) == 101 and len(_on(rows, D(2021, 1, 1))) == 100 and len(_on(rows, D(2024, 1, 1))) == 101
    sizes = {"NIFTY 50": 50, "NIFTY NEXT 50": 50}
    for d in (D(2012, 1, 1), D(2018, 1, 1), D(2025, 1, 1)):
        assert len(_on(n50, d)) in (sizes["NIFTY 50"], 51) and len(_on(nn50, d)) == sizes["NIFTY NEXT 50"]
        assert _on(n50, d) | _on(nn50, d) <= _on(rows, d)


def test_supersede_keeps_the_later_release():
    a = ReleaseEvent("ind_prs12032020", D(2020, 3, 12), D(2020, 3, 27), "NIFTY BANK", "out", "YESBANK", "", "table")
    b = ReleaseEvent("ind_prs16032020", D(2020, 3, 16), D(2020, 3, 19), "NIFTY BANK", "out", "YESBANK", "", "table")
    c = ReleaseEvent("ind_prs01012022", D(2022, 1, 1), D(2022, 3, 31), "NIFTY BANK", "out", "YESBANK", "", "table")
    assert supersede([b, a, c]) == [b, c]


def _members(d, index, rows):
    return [{"date": d, "index": index, "company": f"{s} Ltd.", "industry": "", "symbol": s, "series": "EQ", "isin": i, "isin_key": isin_key(i)} for s, i in rows]


def test_build_end_to_end_offline(tmp_path: Path):
    raw, out = tmp_path / "raw", tmp_path / "out"
    (raw / "releases" / "txt").mkdir(parents=True)
    shutil.copy(FIX / "press-release.html", raw / "releases" / "press-release.html")
    shutil.copy(FIX / "release_table.txt", raw / "releases" / "txt" / "ind_prs20022015.txt")
    names = ["DLF", "JINDALSTEL", "IDEA", "YESBANK", "BANDHANBNK"] + [f"N{k}" for k in range(48)]
    isins = {s: f"INE{k:03d}B01011" for k, s in enumerate(names)}
    pl.DataFrame(
        [{"isin": isins[s], "symbol": s, "valid_from": D(2010, 1, 4), "valid_to": D(2026, 12, 11)} for s in names]
    ).write_parquet(tmp_path / "hist.parquet")
    anchor = D(2026, 12, 13)
    n50 = [(s, isins[s]) for s in ["IDEA", "YESBANK"] + [f"N{k}" for k in range(48)]]
    bank = [(s, isins[s]) for s in ["BANDHANBNK"] + [f"N{k}" for k in range(11)]]
    snap = pl.DataFrame(_members(anchor, "NIFTY 50", n50) + _members(anchor, "NIFTY BANK", bank))
    write_snapshot(out, SnapshotResult(anchor, snap, pl.DataFrame(), {}))
    wb = raw / "wayback" / "nifty50"
    wb.mkdir(parents=True)
    old = [("DLF", isins["DLF"]), ("JINDALSTEL", isins["JINDALSTEL"])] + [(f"N{k}", isins[f"N{k}"]) for k in range(48)]
    (wb / "20150101000000.csv").write_text("Company Name,Industry,Symbol,Series,ISIN Code\n" + "".join(f"{s} Ltd.,X,{s},EQ,{i}\n" for s, i in old))
    from pipeline.indices.wayback import local_captures

    res = build(since=D(2010, 1, 1), out_dir=out, raw_dir=raw, history_path=tmp_path / "hist.parquet", fetcher=None,
                captures=local_captures(raw / "wayback"), indices=("NIFTY 50", "NIFTY BANK"), fixes=[], log=lambda *_: None)
    m = res.membership
    on = lambda d: set(m.filter((pl.col("index") == "NIFTY 50") & (pl.col("valid_from") <= d) & (pl.col("valid_to").is_null() | (pl.col("valid_to") >= d)))["symbol"])  # noqa: E731
    assert {"DLF", "JINDALSTEL"} <= on(D(2015, 3, 26)) and not {"IDEA", "YESBANK"} & on(D(2015, 3, 26))
    assert {"IDEA", "YESBANK"} <= on(D(2015, 3, 27)) and not {"DLF", "JINDALSTEL"} & on(D(2015, 3, 27))
    assert len(on(D(2012, 1, 1))) == 50
    idea = m.filter((pl.col("index") == "NIFTY 50") & (pl.col("symbol") == "IDEA")).row(0, named=True)
    assert idea["source"] == "release:ind_prs20022015.pdf" and idea["valid_to"] is None
    v = res.validation.row(0, named=True)
    assert (v["index"], v["snapshot_date"], v["matched"], v["expected"]) == ("NIFTY 50", D(2015, 1, 1), 50, 50)
    assert res.timelines["NIFTY BANK"].violations == []
    bank = m.filter(pl.col("index") == "NIFTY BANK")
    assert bank.filter(pl.col("symbol") == "YESBANK")["valid_to"].to_list() == [D(2015, 3, 26)]


def test_forward_events_bridge_a_missing_day():
    from pipeline.indices.build import forward_events

    d1, d2, d3 = D(2027, 1, 1), D(2027, 1, 4), D(2027, 1, 5)
    rows = (
        _members(d1, "NIFTY BANK", [("AAA", "INE001A01011"), ("BBB", "INE002A01011")])
        + _members(d2, "NIFTY 50", [("AAA", "INE001A01011")])
        + _members(d3, "NIFTY BANK", [("AAA", "INE001A01011"), ("CCC", "INE003A01011")])
    )
    rel = [ev(D(2027, 1, 5), "in", "CCC", "INE003A01", src="release:r.pdf", index="NIFTY BANK")]
    got = {(e.index, e.action, e.symbol, e.effective, e.source) for e in forward_events(pl.DataFrame(rows), rel)}
    assert got == {
        ("NIFTY BANK", "out", "BBB", d3, "snapshot:2027-01-05"),
        ("NIFTY BANK", "in", "CCC", d3, "release:r.pdf"),
    }
