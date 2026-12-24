"""Headline numbers from company releases (not NSE XBRL) against a results parquet.

Usage: python validate_external.py <nse.parquet>
"""

import sys
from datetime import date

import polars as pl

CR, LAKH = 1e7, 1e5
BSE = "https://www.bseindia.com/xml-data/corpfiling/AttachHis/"
RIL19 = "https://rilstaticasset.akamaized.net/sites/default/files/2022-12/Media-Release-RIL-Q1-(FY-2018-19)-27072018.pdf"
RIL26 = "https://www.ril.com/sites/default/files/2025-07/MediaRelease-RILQ1FY2025-26FinancialandOperationalPerformance.pdf"
HB21 = BSE + "cef638de-9d2f-47fa-88c8-bd427a45f401.pdf"
HB26 = "https://www.hdfc.bank.in/content/dam/hdfcbankpws/in/en/personal-banking/about-us/stakeholders-information/disclosures/other-stock-exchange-disclosure/18/19july2025-board-meeting-outcome-01.pdf"
BF22 = BSE + "c8380ddb-098d-4ac4-9fe8-3f5f42b7adae.pdf"
IN25 = BSE + "5c9d3b1d-3554-4d94-a63c-c0fafa865c3c.pdf"
IN26 = BSE + "f7411fdb-208d-4f2d-95dc-d4f2d2e3070c.pdf"
OB22 = BSE + "ec59f603-3fc5-4a54-a51e-0780c24ab63c.pdf"
MI24 = BSE + "6704a658-b213-4a03-85cc-ecc47b989d8c.pdf"
TC24 = BSE + "8276ed0c-619b-4289-a621-ee030ac31f0a.pdf"
DH19 = "https://www.business-standard.com/amp/article/companies/dhfl-net-profit-up-35-to-rs-4-35-billion-gross-npas-stand-at-0-93-118081301417_1.html"
TC27 = "https://www.freepressjournal.in/business/tcs-net-profit-up-025-to-13884-crore-in-q2-fy27-revenue-rises-to-73188-crore"
C, S = "consolidated", "standalone"

CHECKS = [
    ("RELIANCE", date(2018, 6, 30), 3, C, "revenue_from_operations", 133069 * CR, RIL19),
    ("RELIANCE", date(2018, 6, 30), 3, C, "pat_attributable_to_owners", 9459 * CR, RIL19),
    ("RELIANCE", date(2018, 6, 30), 3, C, "basic_eps", 15.97, RIL19),
    ("RELIANCE", date(2018, 6, 30), 3, S, "profit_after_tax", 8820 * CR, RIL19),
    ("DHFL", date(2018, 6, 30), 3, S, "profit_after_tax", 435.0 * CR, DH19),
    ("HDFCBANK", date(2020, 12, 31), 3, S, "interest_earned", 3007970 * LAKH, HB21),
    ("HDFCBANK", date(2020, 12, 31), 3, S, "profit_after_tax", 875829 * LAKH, HB21),
    ("HDFCBANK", date(2020, 12, 31), 3, S, "gross_npa_ratio", 0.0081, HB21),
    ("HDFCBANK", date(2020, 12, 31), 3, S, "net_npa_ratio", 0.0009, HB21),
    ("HDFCBANK", date(2020, 12, 31), 3, S, "return_on_assets", 0.0055, HB21),
    ("HDFCBANK", date(2020, 12, 31), 9, S, "profit_after_tax", 2293002 * LAKH, HB21),
    ("HDFCBANK", date(2020, 12, 31), 9, C, "interest_earned", 9594548 * LAKH, HB21),
    ("BAJFINANCE", date(2021, 12, 31), 3, C, "profit_before_tax", 2867.98 * CR, BF22),
    ("BAJFINANCE", date(2021, 12, 31), 3, C, "impairment_on_financial_instruments", 1051.17 * CR, BF22),
    ("BAJFINANCE", date(2021, 12, 31), 9, C, "basic_eps", 76.51, BF22),
    ("BAJFINANCE", date(2021, 12, 31), 3, S, "revenue_from_operations", 7523.07 * CR, BF22),
    ("ORIENTBELL", date(2021, 12, 31), 3, S, "revenue_from_operations", 18395 * LAKH, OB22),
    ("ORIENTBELL", date(2021, 12, 31), 9, S, "profit_after_tax", 1485 * LAKH, OB22),
    ("20MICRONS", date(2023, 6, 30), 3, S, "revenue_from_operations", 16183.35 * LAKH, MI24),
    ("20MICRONS", date(2023, 6, 30), 3, S, "profit_before_tax", 1823.41 * LAKH, MI24),
    ("TCS", date(2023, 9, 30), 3, C, "revenue_from_operations", 59692 * CR, TC24),
    ("TCS", date(2023, 9, 30), 3, C, "profit_before_tax", 15330 * CR, TC24),
    ("TCS", date(2023, 9, 30), 3, C, "basic_eps", 31.00, TC24),
    ("INFY", date(2024, 12, 31), 3, C, "revenue_from_operations", 41764 * CR, IN25),
    ("INFY", date(2024, 12, 31), 3, S, "profit_after_tax", 6358 * CR, IN25),
    ("INFY", date(2024, 12, 31), 9, C, "profit_after_tax", 19712 * CR, IN25),
    ("RELIANCE", date(2025, 6, 30), 3, C, "revenue_from_operations", 248660 * CR, RIL26),
    ("RELIANCE", date(2025, 6, 30), 3, C, "pat_attributable_to_owners", 26994 * CR, RIL26),
    ("RELIANCE", date(2025, 6, 30), 3, C, "basic_eps", 19.95, RIL26),
    ("HDFCBANK", date(2025, 6, 30), 3, S, "interest_earned", 77470.20 * CR, HB26),
    ("HDFCBANK", date(2025, 6, 30), 3, S, "profit_after_tax", 18155.21 * CR, HB26),
    ("HDFCBANK", date(2025, 6, 30), 3, S, "gross_npa_ratio", 0.0140, HB26),
    ("INFY", date(2025, 12, 31), 3, C, "revenue_from_operations", 45479 * CR, IN26),
    ("INFY", date(2025, 12, 31), 3, S, "profit_after_tax", 7363 * CR, IN26),
    ("INFY", date(2025, 12, 31), 9, S, "revenue_from_operations", 110178 * CR, IN26),
    ("INFY", date(2025, 12, 31), 3, C, "basic_eps", 16.17, IN26),
    ("TCS", date(2026, 9, 30), 3, C, "revenue_from_operations", 73188 * CR, TC27),
    ("TCS", date(2026, 9, 30), 3, C, "pat_attributable_to_owners", 13884 * CR, TC27),
]


def main(path: str) -> int:
    df = pl.read_parquet(path)
    bad = 0
    for sym, end, months, nature, field, want, url in CHECKS:
        r = df.filter(
            (pl.col("symbol") == sym) & (pl.col("period_end") == end) & (pl.col("period_months") == months) & (pl.col("nature") == nature)
        ).sort("broadcast_at")
        got = r[field].to_list()
        ok = any(g is not None and abs(g - want) <= 0.0011 * abs(want) for g in got)
        state = "no_row" if not got else "ok" if ok else "DIFF"
        bad += state == "DIFF"
        print(f"{state}\t{sym}\t{end}\t{months}m\t{nature}\t{field}\t{want:.6g}\t{got}\t{url}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
