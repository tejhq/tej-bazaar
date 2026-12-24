"""Rows whose amounts are off by a power of ten, found from the company's other filings.

Amounts are never corrected. Each row is compared, per month, with the newest
version of the company's other periods inside WINDOW_DAYS. A real change in
business moves income; only a unit slip also moves paid-up capital and the
share count implied by profit over EPS by the same power of ten.
"""

from __future__ import annotations

import polars as pl

from pipeline.results.parse import sanity_flags

SCALE = "scale_suspect"
WINDOW_DAYS = 460
# Largest real paid-up equity on NSE: Vodafone Idea, 1.08 lakh crore. A listed company has at least 1 lakh.
CAPITAL_MAX, CAPITAL_HIGH, CAPITAL_MIN = 2e12, 1e12, 1e5
FLOWS = ("inc", "exp", "dep", "fin")


def _log(e: pl.Expr) -> pl.Expr:
    return pl.when(e.abs() > 0).then(e.abs().log10())


def _first(*cols: str) -> pl.Expr:
    return pl.coalesce(*(pl.when(pl.col(c) != 0).then(pl.col(c)) for c in cols))


def _near(e: pl.Expr, n: pl.Expr | int, tol: float) -> pl.Expr:
    return ((e - n).abs() <= tol).fill_null(False)


def _amounts(df: pl.DataFrame) -> pl.DataFrame:
    """log10 of the per-month flows, capital and share counts of every row."""
    m = pl.col("period_months").cast(pl.Float64)
    cap, eps = pl.col("paid_up_equity_capital"), pl.col("basic_eps")
    par = _log(cap / pl.when(pl.col("face_value") > 0).then(pl.col("face_value")))
    a = df.select(
        "_i", "symbol", "nature", "filing_id", "period_end", "period_months", "broadcast_at",
        _log(_first("total_income", "revenue_from_operations", "interest_earned") / m).alias("inc"),
        _log(pl.col("total_expenses") / m).alias("exp"),
        _log(pl.col("depreciation") / m).alias("dep"),
        _log(_first("finance_costs", "interest_expended") / m).alias("fin"),
        _log(cap).alias("cap"),
        _log(pl.col("profit_after_tax") / pl.when(eps.abs() >= 0.05).then(eps)).alias("shares"),
        par.alias("_par"),
        cap.alias("_cap"),
    )
    agrees = _near(pl.col("shares"), pl.col("_par"), 0.5)
    absurd = (pl.col("_cap") > CAPITAL_MAX) | ((pl.col("_cap") > CAPITAL_HIGH) & ~agrees) | pl.col("_cap").is_between(0, CAPITAL_MIN, closed="none")
    contradicted = ((pl.col("shares") - pl.col("_par")).abs() > 0.5).fill_null(False)
    return a.with_columns(absurd.fill_null(False).alias("absurd"), agrees.alias("agrees")).with_columns(
        pl.when(~pl.col("absurd") & ~contradicted).then(pl.col("cap")).alias("sane")
    ).drop("_par", "_cap")


def _gaps(a: pl.DataFrame, bad: pl.Series) -> pl.DataFrame:
    """Median log10 distance of each row's amounts from the company's other filings."""
    seq = pl.col("filing_id").cast(pl.Int64, strict=False)
    ref = (
        a.filter(~pl.col("_i").is_in(bad.implode()))
        .sort("broadcast_at", seq, "filing_id")
        .unique(["symbol", "nature", "period_end", "period_months"], keep="last", maintain_order=True)
        .select("symbol", "nature", "filing_id", "period_end", "period_months", "broadcast_at", *FLOWS, "shares", pl.col("sane").alias("cap"))
    )
    j = a.join(ref, on="symbol", suffix="_o").filter(
        pl.col("filing_id") != pl.col("filing_id_o"),
        (pl.col("period_end") - pl.col("period_end_o")).dt.total_days().abs() <= WINDOW_DAYS,
    )
    same = pl.col("nature") == pl.col("nature_o")
    newer = (
        same & (pl.col("period_end") == pl.col("period_end_o")) & (pl.col("period_months") == pl.col("period_months_o"))
        & (pl.col("broadcast_at") <= pl.col("broadcast_at_o"))
    )

    def gap(c: str) -> pl.Expr:
        return pl.col(c) - pl.col(f"{c}_o")

    g = j.group_by("_i").agg(
        *(gap(c).filter(same).median().alias(f"d_{c}") for c in FLOWS),
        gap("cap").median().alias("d_cap"),
        gap("shares").median().alias("d_shares"),
        gap("cap").filter(pl.col("period_end_o") < pl.col("period_end")).median().alias("cap_before"),
        gap("cap").filter(pl.col("period_end_o") > pl.col("period_end")).median().alias("cap_after"),
        *(gap(c).filter(newer).first().alias(f"new_{c}") for c in ("inc", "exp", "cap")),
        pl.col("period_end_o").n_unique().alias("n_ref"),
    )
    own = (pl.col("cap") - pl.col("sane").median().over("symbol")).alias("cap_all")
    return a.select("_i", "absurd", "agrees", own).join(g, on="_i", how="left")


def _rules(s: pl.DataFrame) -> pl.DataFrame:
    # The whole history must lean the same way, or it is the neighbours that are wrong.
    n = pl.when((pl.col("cap_all") * pl.col("d_cap") > 0) & (pl.col("cap_all").abs() > 0.5)).then(pl.col("d_cap").round())
    m = pl.col("d_inc").round()
    before, after = pl.col("cap_before"), pl.col("cap_after")
    two = before.is_not_null() & after.is_not_null()
    sides = _near(before, n, 0.15) & _near(after, n, 0.15)
    flow = _near(pl.col("d_inc"), n, 0.35) & _near(pl.col("d_exp"), n, 0.35)
    loose = _near(pl.col("d_inc"), n, 0.75) | _near(pl.col("d_exp"), n, 0.75)
    cap = _near(pl.col("d_cap"), n, 0.15)
    shares = pl.col("d_shares").is_null() | _near(pl.col("d_shares"), n, 0.35)
    whole = (cap & sides & (flow | _near(pl.col("d_shares"), n, 0.15))) | (shares & flow & (cap | (n.abs() >= 2))) | (shares & loose & cap & sides)
    unmoved = _near(pl.col("d_shares"), 0, 0.15) | _near(pl.col("d_cap"), 0, 0.15)
    flows = (m.abs() >= 2) & ~unmoved & pl.all_horizontal(_near(pl.col(f"d_{c}"), m, 0.15) for c in FLOWS)
    own = pl.col("cap_all")
    capital = (n != 0) & (pl.col("d_shares").is_null() | _near(pl.col("d_shares"), 0, 0.15)) & (
        (_near(before, n, 0.05) & _near(after, n, 0.05))
        | (~two & (n.abs() >= 2) & (pl.col("n_ref") >= 2) & _near(pl.col("d_cap"), n, 0.02))
    )
    history = (own.abs() > 2.9) & _near(own, own.round(), 0.1) & (_near(before, own.round(), 0.1) | _near(after, own.round(), 0.1))
    v = pl.col("new_inc").round()
    revised = (v != 0) & pl.all_horizontal(_near(pl.col(f"new_{c}"), v, 0.02) for c in ("inc", "exp", "cap"))
    return s.select(
        "_i", "absurd",
        ((n != 0) & whole).fill_null(False).alias("whole"),
        flows.fill_null(False).alias("flows"),
        ((capital.fill_null(False) | history) & ~pl.col("agrees")).alias("capital"),
        revised.fill_null(False).alias("revised"),
        *(c for c in s.columns if c not in ("_i", "absurd")),
    )


RULES = ("whole", "flows", "capital", "absurd", "revised")


def explain(df: pl.DataFrame) -> pl.DataFrame:
    """Which rule fires on each row, in row order. The second pass leaves out filings the first one caught."""
    a = _amounts(df.with_row_index("_i"))
    first = _rules(_gaps(a, pl.Series([], dtype=pl.UInt32)))
    bad = first.filter(pl.any_horizontal(RULES))["_i"]
    return _rules(_gaps(a, bad)).sort("_i")


def scale_slips(df: pl.DataFrame) -> pl.Series:
    """True where `scale_suspect` belongs: the row contradicts itself, or the company's other filings.

    A function of the filed amounts alone, so a stored flag is never an input.
    """
    cols = ["paid_up_equity_capital", "face_value", "pat_attributable_to_owners", "profit_after_tax", "basic_eps"]
    alone = pl.Series([SCALE in sanity_flags(r) for r in df.select(cols).iter_rows(named=True)], dtype=pl.Boolean)
    return alone | explain(df).select(pl.any_horizontal(RULES).alias("slip"))["slip"]


# Gross NPA under 0.5% with interest income under 0.5% of the loans it implies: the ratio was divided by 100 twice.
RATIO_LOW, YIELD_LOW, CET1_LOW = 0.005, 0.005, 0.03


def small_ratios(df: pl.DataFrame) -> pl.DataFrame:
    """One boolean per bank ratio: filed about 100x too small, judged from the same row only."""
    c = pl.col
    months = c("period_months").cast(pl.Float64)
    interest = c("interest_earned") * 12 / months
    pat = c("profit_after_tax") * 12 / months
    gross, net, cet1, roa = c("gross_npa_ratio"), c("net_npa_ratio"), c("cet1_ratio"), c("return_on_assets")
    low = gross.is_between(0, RATIO_LOW, closed="none") & (c("gross_npa") > 0) & (interest > 0) & (interest * gross < YIELD_LOW * c("gross_npa"))
    implied_net = gross * c("net_npa") / c("gross_npa")
    low_net = (low & (net < RATIO_LOW) & (c("net_npa") > 0)) | (~low & (gross > 0) & (c("gross_npa") > 0) & (net > 0) & (net < 0.03 * implied_net))
    # Failing banks do report 1% (Lakshmi Vilas, Yes Bank in 2019), so a low CET1 alone proves nothing.
    sound = (c("profit_after_tax") > 0) & ((cet1 < 0.006) | gross.is_between(0, 0.05, closed="none"))
    low_cet1 = cet1.is_between(0, CET1_LOW, closed="none") & (low | sound)
    low_at1 = low_cet1 & c("additional_tier1_ratio").is_between(0, RATIO_LOW, closed="none")
    low_roa = (low | low_cet1) & (roa.abs() < 0.1 * (pat / (interest / 0.08)).abs())
    bank = c("format") == "bank"
    marks = {
        "gross_npa_ratio": low, "net_npa_ratio": low_net, "cet1_ratio": low_cet1,
        "additional_tier1_ratio": low_at1, "return_on_assets": low_roa,
    }
    return df.select((bank & e).fill_null(False).alias(f) for f, e in marks.items())
