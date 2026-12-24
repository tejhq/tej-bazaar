"""Cross-check built quarterly results against the archived XBRL text for sample symbols.

Usage: .venv/bin/python research/quarterly-results/validate.py [SYM,...]
Reads data/fundamentals/out/fundamentals/results/nse.parquet and the raw archive.
The XBRL side is read with a plain regex, independent of pipeline.results.parse.
"""

import re
import sys
from pathlib import Path

import polars as pl

from pipeline.results import fetch

DATA = Path("data/fundamentals")
RAW = DATA / "raw" / "results" / "nse"
SYMS = (sys.argv[1] if len(sys.argv) > 1 else "RELIANCE,TCS,HDFCBANK,BAJFINANCE,INFY,SUKHJITS,SPECTSTM,UTKARSHBNK").split(",")
REV = ("RevenueFromOperations", "InterestEarned")
PAT = ("ProfitLossForPeriod", "ProfitLossForThePeriod")
EPS = ("BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations", "BasicEarningsPerShareAfterExtraordinaryItems")


def raw_fact(text: str, names: tuple[str, ...]) -> float | None:
    for n in names:
        m = re.search(rf"<[\w-]+:{n}\b[^>]*contextRef=\"OneD\"[^>]*>([^<]+)<", text)
        if m:
            return float(m.group(1))
    return None


def main() -> None:
    df = pl.read_parquet(DATA / "out" / "fundamentals" / "results" / "nse.parquet")
    have = fetch.archived(RAW)
    rows = []
    for r in df.filter(pl.col("symbol").is_in(SYMS) & pl.col("is_reporting_period")).sort("symbol", "period_end", "nature", "broadcast_at").iter_rows(named=True):
        text = fetch.read_zst(have[fetch.xbrl_name(r["xbrl_url"])]).decode("utf-8", "replace")
        rev = r["revenue_from_operations"] if r["format"] != "bank" else r["interest_earned"]
        x_rev, x_pat, x_eps = raw_fact(text, REV if r["format"] != "bank" else REV[1:]), raw_fact(text, PAT), raw_fact(text, EPS)
        shares = r["paid_up_equity_capital"] / r["face_value"] if r["paid_up_equity_capital"] and r["face_value"] else None
        earn = r["pat_attributable_to_owners"] if r["pat_attributable_to_owners"] is not None else r["profit_after_tax"]
        implied = earn / shares if shares and earn is not None else None
        rows.append(
            {
                "symbol": r["symbol"],
                "fmt": r["format"],
                "nature": r["nature"][:4],
                "period_end": r["period_end"],
                "m": r["period_months"],
                "rev": r["type_sub"][:3],
                "revenue_cr": None if rev is None else round(rev / 1e7, 2),
                "pat_cr": round(r["profit_after_tax"] / 1e7, 2),
                "eps": r["basic_eps"],
                "eps_implied": None if implied is None else round(implied, 2),
                "rev_ok": rev == x_rev,
                "pat_ok": r["profit_after_tax"] == x_pat,
                "eps_ok": r["basic_eps"] == x_eps,
                "flags": r["flags"],
            }
        )
    out = pl.DataFrame(rows)
    with pl.Config(tbl_rows=400, tbl_cols=20, tbl_width_chars=220, fmt_str_lengths=40):
        print(out)
    print("mismatches:", out.filter(~(pl.col("rev_ok") & pl.col("pat_ok") & pl.col("eps_ok"))).height, "of", out.height)


if __name__ == "__main__":
    main()
