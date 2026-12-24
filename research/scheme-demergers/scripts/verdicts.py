"""Write verdicts.csv: every scheme row and every unexplained fall, listed or not, with the reason."""
from pathlib import Path

import polars as pl

from pipeline.actions.curated import load_curated

ROOT = Path(__file__).resolve().parents[1]
FALL, MIN_PRICE = -0.208, 5
NO_SHARES = {
    ("HINDMOTOR", "2011-01-27"): ("capital reduction", "https://niftyindices.com/Press_Release/ind_prs18012011.pdf"),
    ("STAN", "2015-11-30"): ("not a demerger", "NSE subject: cash-out"),
    ("INTELLECT", "2015-01-16"): ("not a demerger", "NSE subject: record date to ascertain eligible members; price rose"),
    ("GRANDFONRY", "2016-03-21"): ("capital reduction", "NSE subject"),
    ("MONNETISPA", "2018-08-29"): ("capital reduction", "NSE subject"),
    ("MAXIND", "2022-07-26"): ("capital reduction", "NSE subject"),
    ("MELSTAR", "2024-08-16"): ("capital reduction", "NSE subject"),
    ("EASTSILK", "2024-11-22"): ("capital reduction", "NSE subject"),
    ("IFGLREFRAC", "2017-09-14"): ("amalgamation", "NSE subject"),
    ("PENPEBS", "2019-06-07"): ("amalgamation", "NSE subject"),
    ("DVL", "2010-07-15"): ("unknown", "no source found; no earlier price series, so nothing to adjust"),
    ("PAISALO", "2012-01-05"): ("unknown", "scheme with S. E. Power; share entitlement not confirmed; price rose 14%"),
    ("DTIL", "2021-08-05"): ("missed bonus", "1:2 bonus, absent from the NSE feed: https://www.business-standard.com/article/news-cm/board-of-dhunseri-tea-industries-approves-bonus-issue-in-ratio-of-1-2-121062901438_1.html"),
}
FUNDS = {"UTISUNDER", "M50", "ISENSEX", "ICNX100", "SETF10GILT", "LICNETFSEN", "NIFTYEES"}

ev = pl.read_csv(ROOT / "events.csv", infer_schema_length=None)
rows = [
    {"symbol": r["symbol"], "ex_date": r["ex_date"], "verdict": r["ltype"], "new_company": r["new_company"], "raw_return": r["raw"],
     "adjusted_before": r["old"], "adjusted_after": r["new"], "evidence": r["source"]}
    for r in ev.iter_rows(named=True)
]
listed = {(c.symbol, str(c.ex_date)) for c in load_curated().values()} | {(c.traded_symbol, str(c.ex_date)) for c in load_curated().values()}
listed |= {("PGIL", "2014-06-02"), ("ICICINXT50", "2018-11-16")}
for r in pl.read_csv(ROOT / "cache/candidates.csv", infer_schema_length=None).iter_rows(named=True):
    key = (r["symbol"], r["ex_date"])
    if key in listed:
        continue
    if r["subject"] is None and not ((r["adjmove"] or 0) < FALL and (r["prev_close"] or 0) > MIN_PRICE):
        continue
    if key in NO_SHARES:
        verdict, why = NO_SHARES[key]
    elif r["subject"] is not None:
        raise SystemExit(f"no verdict for {key}: {r['subject']}")
    elif " rights: " in (r["near"] or ""):
        verdict, why = "rights issue", r["near"]
    elif r["symbol"] in FUNDS:
        verdict, why = "market fall", "thinly traded fund; ratio is not a unit split"
    else:
        verdict, why = "market fall", "no scheme on record; price fall not sourced one by one"
    rows.append({"symbol": r["symbol"], "ex_date": r["ex_date"], "verdict": verdict, "new_company": None, "raw_return": r["move"],
                 "adjusted_before": r["adjmove"], "adjusted_after": r["adjmove"], "evidence": why})
out = pl.DataFrame(rows, infer_schema_length=None).sort("ex_date", "symbol")
out.write_csv(ROOT / "verdicts.csv")
print(out["verdict"].value_counts(sort=True))
