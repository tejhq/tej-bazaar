from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

from pipeline.indices.fixes import apply_event_fixes, load_fixes
from pipeline.indices.parse_release import ReleaseEvent
from pipeline.indices.wayback import classify, pick
from pipeline.publish_r2 import publish_to_r2

D = date


def test_fixes_shift_drop_add(tmp_path: Path):
    p = tmp_path / "fixes.csv"
    p.write_text(
        "# comment\n"
        "kind,index,action,symbol,name,isin,release,effective,new_effective,note\n"
        "shift,NIFTY 50,,,,,r1,2020-03-27,2020-03-19,\n"
        "drop,,,,,,r1,2020-03-27,,void\n"
        "add,NIFTY BANK,in,YESBANK,Yes Bank Ltd,,r2,2025-12-31,,\n"
    )
    fixes = load_fixes(p)
    ev = [
        ReleaseEvent("r1", D(2020, 2, 18), D(2020, 3, 27), "NIFTY 50", "in", "NESTLEIND", "", "table"),
        ReleaseEvent("r1", D(2020, 2, 18), D(2020, 3, 27), "NIFTY 500", "in", "X", "", "table"),
    ]
    out = apply_event_fixes(ev, fixes)
    assert [(e.index, e.symbol, e.effective, e.kind) for e in out] == [
        ("NIFTY 50", "NESTLEIND", D(2020, 3, 19), "table"),
        ("NIFTY BANK", "YESBANK", D(2025, 12, 31), "manual"),
    ]


def test_shipped_fixes_file_parses():
    assert all(f.kind in {"drop", "add", "shift", "symbol", "name"} for f in load_fixes())


def test_wayback_classify_and_pick():
    assert classify("http://www.nseindia.com:80/content/indices/ind_niftylist.csv") == "NIFTY 50"
    assert classify("https://www.niftyindices.com/IndexConstituent/ind_niftynext50list.csv?x=1") == "NIFTY NEXT 50"
    assert classify("https://archives.nseindia.com/content/indices/ind_cnx500list.csv") == "NIFTY 500"
    assert classify("https://archives.nseindia.com/content/indices/ind_niftymidcap50list.csv") is None
    rows = [(f"20{y:02d}0101000000", "nseindia.com/content/indices/ind_niftylist.csv", f"d{y}") for y in range(5, 25)]
    rows.append(("20200101000000", "nseindia.com/content/indices/ind_niftylist.csv", "d20"))
    got = pick(rows, "NIFTY 50", D(2010, 1, 1), 4)
    assert [ts[:4] for ts, _ in got] == ["2010", "2015", "2019", "2024"]


def test_indices_tables_are_short_cached(tmp_path: Path):
    for rel in ("indices/membership.parquet", "indices/snapshots/year=2026/date=2026-01-02.parquet"):
        f = tmp_path / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_bytes(b"x")
    client = MagicMock()
    client.head_object.side_effect = Exception("Not Found: 404")
    publish_to_r2(tmp_path, client=client, today=D(2026, 12, 14))
    cc = {c.kwargs["Key"]: c.kwargs["CacheControl"] for c in client.put_object.call_args_list}
    assert "immutable" not in cc["indices/membership.parquet"]
    assert "immutable" in cc["indices/snapshots/year=2026/date=2026-01-02.parquet"]
