"""Cumulative back-adjustment of prices using corporate-action factors.

Given a price series and a list of corporate actions (already classified +
normalized), produce a back-adjusted price series where the historical
prices are scaled so a continuous chart can be drawn across splits, bonus
issues, and dividends.

Convention: factors are applied to prices BEFORE the ex_date. The price on
ex_date itself is the post-action price and stays unchanged. So the
cumulative factor at any date D is the product of factors of all actions
whose ex_date is strictly greater than D.

The price on ex_date itself ("post-action") and the unadjusted historical
price both remain in the output. Adjusted close is added as `adj_close`,
the cumulative factor as `adj_factor_cumulative`.
"""

from __future__ import annotations

import numpy as np
import polars as pl

from pipeline.actions.factors import compute_factor, demerger_factor
from pipeline.actions.schema import CorporateAction
from pipeline.symbol_history import build_symbol_history

DEMERGER_MAX_PREV_GAP_DAYS = 10
DEMERGER_MAX_EX_GAP_DAYS = 5
DEMERGER_NOISE_WINDOW = 120
DEMERGER_NOISE_MIN_OBS = 20

DEMERGER_AUDIT_SCHEMA: dict[str, pl.DataType] = {
    "isin": pl.Utf8,
    "symbol": pl.Utf8,
    "ex_date": pl.Date,
    "prev_date": pl.Date,
    "prev_close": pl.Float64,
    "session_date": pl.Date,
    "session_open": pl.Float64,
    "session_close": pl.Float64,
    "gap_sigma": pl.Float64,
    "other_factor": pl.Float64,
    "value": pl.Float64,
    "factor": pl.Float64,
    "method": pl.Utf8,
    "status": pl.Utf8,
    "reason": pl.Utf8,
}


def compute_action_factors(
    actions: pl.DataFrame,
    prices: pl.DataFrame,
) -> pl.DataFrame:
    """Per-action factors, see `compute_action_factors_with_audit`."""
    return compute_action_factors_with_audit(actions, prices)[0]


def compute_action_factors_with_audit(
    actions: pl.DataFrame,
    prices: pl.DataFrame,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Compute per-action adjustment factor, plus the demerger decisions.

    For dividend actions, looks up the close on the trading day immediately
    preceding `ex_date` from `prices`. Returns a DataFrame with columns
    (isin, ex_date, factor).

    Actions without an ISIN are dropped: back-adjustment is keyed on ISIN
    so symbol-only rows can't be joined safely against the price series.

    `prices` must have columns (isin, date, close). Demergers also need
    `open`; without it they stay at 1.0 and are logged as skipped.
    """
    _require_columns(prices, ["isin", "date", "close"])
    empty = pl.DataFrame(schema={"isin": pl.Utf8, "ex_date": pl.Date, "factor": pl.Float64})
    empty_audit = pl.DataFrame(schema=DEMERGER_AUDIT_SCHEMA)
    if actions.height == 0:
        return empty, empty_audit

    # Drop ISIN-less rows: no join key. The feed sometimes repeats a row exactly; it is one action.
    a = actions.filter(pl.col("isin").is_not_null()).unique(maintain_order=True)
    if a.height == 0:
        return empty, empty_audit

    # prev_close lookup: for each (isin, ex_date), find max(close) on dates < ex_date.
    # join_asof "backward" finds the closest right row with key <= left.key. We want
    # strictly less than, so subtract 1 day from the action's ex_date as the join key.
    a_with_lookup = a.with_columns(
        _join_key=pl.col("ex_date") - pl.duration(days=1)
    ).sort(["isin", "_join_key"])
    p_sorted = prices.select(["isin", "date", "close"]).sort(["isin", "date"])

    joined = a_with_lookup.join_asof(
        p_sorted.rename({"date": "_p_date", "close": "_prev_close"}),
        left_on="_join_key",
        right_on="_p_date",
        by="isin",
        strategy="backward",
    )

    factors: list[float] = []
    isins: list[str] = []
    ex_dates: list = []
    for row in joined.iter_rows(named=True):
        ca = _row_to_action(row)
        prev_close = row.get("_prev_close")
        factors.append(compute_factor(ca, prev_close=prev_close))
        isins.append(row["isin"])
        ex_dates.append(row["ex_date"])

    out = pl.DataFrame(
        {"isin": isins, "ex_date": ex_dates, "factor": factors},
        schema={"isin": pl.Utf8, "ex_date": pl.Date, "factor": pl.Float64},
    )
    is_dem = (joined["type"] == "demerger").to_list()
    if not any(is_dem):
        return out, empty_audit

    other = (
        out.filter(~pl.Series(is_dem))
        .group_by("isin", "ex_date")
        .agg(other_factor=pl.col("factor").product())
    )
    dem = joined.filter(pl.col("type") == "demerger").select(
        "isin", "symbol", "ex_date", *(["basis"] if "basis" in joined.columns else [])
    )
    audit = demerger_audit(dem, prices, other)
    # One factor per (isin, ex_date): a repeated demerger row adds nothing.
    seen: set = set()
    lookup = {(r["isin"], r["ex_date"]): r["factor"] for r in audit.iter_rows(named=True)}
    new = []
    for i, row in enumerate(out.iter_rows(named=True)):
        if not is_dem[i]:
            new.append(row["factor"])
            continue
        key = (row["isin"], row["ex_date"])
        new.append(1.0 if key in seen else lookup.get(key, 1.0))
        seen.add(key)
    return out.with_columns(factor=pl.Series(new, dtype=pl.Float64)), audit


def demerger_audit(
    demergers: pl.DataFrame,
    prices: pl.DataFrame,
    other_factors: pl.DataFrame | None = None,
) -> pl.DataFrame:
    """One row per (isin, ex_date) demerger: the prices used, V, factor,
    and whether it was applied.

    `demergers` has (isin, symbol, ex_date) and optionally `basis`, set only by
    `pipeline.actions.curated`: `close` prices from the ex-date close, `open` from
    the open even when the close disagrees. `prices` has (isin, date, close) and
    `open`. `other_factors` has (isin, ex_date, other_factor).
    """
    d = (
        demergers.filter(pl.col("isin").is_not_null())
        .unique(["isin", "ex_date"], keep="first", maintain_order=True)
        .sort(["isin", "ex_date"])
    )
    if d.is_empty():
        return pl.DataFrame(schema=DEMERGER_AUDIT_SCHEMA)
    if other_factors is not None and not other_factors.is_empty():
        d = d.join(other_factors, on=["isin", "ex_date"], how="left")
    else:
        d = d.with_columns(other_factor=pl.lit(None, dtype=pl.Float64))

    has_open = "open" in prices.columns
    px = (
        prices.filter(pl.col("isin").is_in(d["isin"].unique().implode()))
        .select(
            "isin", "date",
            (pl.col("open") if has_open else pl.lit(None)).cast(pl.Float64).alias("open"),
            pl.col("close").cast(pl.Float64),
        )
        .unique(["isin", "date"], keep="first")
        .sort(["isin", "date"])
    )
    px = px.with_columns(
        gap=(pl.col("open") / pl.col("close").shift(1).over("isin")).log()
    )
    d = d.with_columns(_k=pl.col("ex_date") - pl.duration(days=1)).sort(["isin", "_k"])
    d = d.join_asof(
        px.select("isin", prev_date="date", prev_close="close"),
        left_on="_k", right_on="prev_date", by="isin", strategy="backward",
    ).sort(["isin", "ex_date"])
    d = d.join_asof(
        px.select("isin", session_date="date", session_open="open", session_close="close"),
        left_on="ex_date", right_on="session_date", by="isin", strategy="forward",
    )

    gaps = {k[0]: g for k, g in px.partition_by("isin", as_dict=True).items()}
    rows = []
    for r in d.iter_rows(named=True):
        g = gaps.get(r["isin"])
        sigma = None
        if g is not None:
            hist = g.filter(pl.col("date") < r["ex_date"]).tail(DEMERGER_NOISE_WINDOW)["gap"].drop_nulls()
            hist = hist.filter(hist.is_finite())
            if hist.len() >= DEMERGER_NOISE_MIN_OBS:
                sigma = float(hist.std())
        r["gap_sigma"] = sigma
        stale_prev = r["prev_date"] is None or (r["ex_date"] - r["prev_date"]).days > DEMERGER_MAX_PREV_GAP_DAYS
        late_session = r["session_date"] is None or (r["session_date"] - r["ex_date"]).days > DEMERGER_MAX_EX_GAP_DAYS
        if not has_open:
            dec = demerger_factor(None, None, None, None)
            reason = "no_open_column"
        elif stale_prev:
            dec, reason = demerger_factor(None, None, None, None), "stale_prev_session"
        elif late_session:
            dec, reason = demerger_factor(None, None, None, None), "no_ex_session"
        else:
            basis = r.get("basis")
            dec = demerger_factor(
                r["prev_close"],
                r["session_close"] if basis == "close" else r["session_open"],
                None if basis == "open" else r["session_close"],
                sigma,
                r["other_factor"] or 1.0,
            )
            reason = dec.reason
        r["factor"] = dec.factor
        r["status"] = dec.status
        r["reason"] = reason
        r["method"] = "ex_close" if r.get("basis") == "close" else "ex_open"
        r["value"] = (
            r["prev_close"] * (r["other_factor"] or 1.0) * (1.0 - dec.factor)
            if dec.status == "adjusted" else None
        )
        rows.append({k: r.get(k) for k in DEMERGER_AUDIT_SCHEMA})
    return pl.DataFrame(rows, schema=DEMERGER_AUDIT_SCHEMA, orient="row").sort(["ex_date", "isin"])


def back_adjust(
    prices: pl.DataFrame,
    action_factors: pl.DataFrame,
) -> pl.DataFrame:
    """Add `adj_factor_cumulative` and `adj_close` columns.

    `prices` keeps every original column, with two added:
      * adj_factor_cumulative: product of factors of all actions with
        ex_date > date for that ISIN. 1.0 when no later actions.
      * adj_close: close * adj_factor_cumulative.

    `action_factors` must have columns (isin, ex_date, factor). Use
    `compute_action_factors` to build it from raw actions.
    """
    _require_columns(prices, ["isin", "date", "close"])
    _require_columns(action_factors, ["isin", "ex_date", "factor"])

    if action_factors.height == 0:
        return prices.with_columns(
            adj_factor_cumulative=pl.lit(1.0, dtype=pl.Float64),
            adj_close=pl.col("close").cast(pl.Float64),
        )

    # Per-ISIN numpy: searchsorted into action ex_dates, look up reverse cum_prod.
    out_chunks: list[pl.DataFrame] = []
    isins_with_actions = set(action_factors["isin"].unique().to_list())

    for key, p_df in prices.partition_by("isin", as_dict=True).items():
        isin = key[0] if isinstance(key, tuple) else key
        p_df = p_df.sort("date")

        if isin not in isins_with_actions:
            out_chunks.append(p_df.with_columns(
                adj_factor_cumulative=pl.lit(1.0, dtype=pl.Float64),
                adj_close=pl.col("close").cast(pl.Float64),
            ))
            continue

        a_df = action_factors.filter(pl.col("isin") == isin).sort("ex_date")
        a_dates = a_df["ex_date"].to_numpy()
        a_factors = a_df["factor"].to_numpy()

        rev_cum = np.cumprod(a_factors[::-1])[::-1]

        p_dates = p_df["date"].to_numpy()
        # searchsorted side="right" returns idx s.t. a_dates[idx-1] <= v < a_dates[idx].
        # We want first idx where a_dates[idx] > p_date, equivalent to side="right"
        # because for ties (p_date == ex_date), action does NOT apply to that price.
        idx = np.searchsorted(a_dates, p_dates, side="right")
        cum = np.where(idx < len(a_factors), rev_cum[np.minimum(idx, len(a_factors) - 1)], 1.0)

        out_chunks.append(p_df.with_columns(
            adj_factor_cumulative=pl.Series(cum, dtype=pl.Float64),
            adj_close=pl.col("close").cast(pl.Float64) * pl.Series(cum),
        ))

    return pl.concat(out_chunks)


def resolve_isin_via_symbol_history(
    actions: pl.DataFrame, prices: pl.DataFrame
) -> pl.DataFrame:
    """Override `actions.isin` with the ISIN that `actions.symbol` traded
    under on `actions.ex_date`, using `prices` as the authoritative ledger.

    Why: NSE's corporate-actions API sometimes tags actions to a stale
    ISIN that no longer reflects the trading instrument. The clearest
    case is HDFC Bank: post-merger (July 2023) the ticker `HDFCBANK`
    trades under `INE040A01034`, yet NSE still reports its 2025 1:1 bonus
    against the legacy HDFC Ltd ISIN `INE040A01018`. Joining actions to
    prices by that stale ISIN drops the bonus on the floor and leaves
    pre-event prices ~2x too high.

    For each action, we look up the symbol in symbol_history at the action's
    ex_date and rewrite the ISIN to whatever the symbol actually traded
    under that day. If lookup fails (delisted at ex_date, or symbol absent
    from price history), the original ISIN is kept.
    """
    _require_columns(actions, ["symbol", "ex_date", "isin"])
    _require_columns(prices, ["symbol", "isin", "date"])

    if actions.height == 0:
        return actions

    exchange = (
        actions["exchange"][0] if "exchange" in actions.columns and actions.height > 0
        else "?"
    )
    history = build_symbol_history(prices, exchange)

    # For each action, attach the factor to the ISIN that the symbol's
    # active interval started on STRICTLY BEFORE ex_date. Two cases:
    #  - Dividend / bonus on a stable ISIN: the active interval starts long
    #    before ex_date; we pick that interval's ISIN (== current ISIN).
    #  - Split with face-value change: the ISIN flips on ex_date itself, so
    #    the new interval has valid_from == ex_date. The strict `<` skips
    #    that brand-new interval and reaches back to the prior one. The
    #    factor then attaches to the OLD ISIN, which carries the long
    #    pre-event price history.
    #
    # One as-of join by symbol finds the latest interval starting before
    # ex_date. As in compute_action_factors, "strictly before" is a backward
    # join on ex_date minus one day.
    intervals = history.select(
        "symbol", "valid_from", _resolved_isin=pl.col("isin")
    ).sort(["symbol", "valid_from"])
    resolved = (
        actions.with_row_index("_row")
        .with_columns(_join_key=pl.col("ex_date") - pl.duration(days=1))
        .sort(["symbol", "_join_key"])
        .join_asof(
            intervals,
            left_on="_join_key",
            right_on="valid_from",
            by="symbol",
            strategy="backward",
        )
        .sort("_row")
    )
    # No prior interval (action precedes our price coverage): keep the
    # original ISIN; if it doesn't match anything, the join in
    # compute_action_factors will simply drop the row.
    return actions.with_columns(
        isin=resolved.select(pl.coalesce("_resolved_isin", "isin").cast(pl.Utf8)).to_series()
    )


def fill_missing_action_isins(actions: pl.DataFrame, prices: pl.DataFrame) -> pl.DataFrame:
    """Fill null or empty action ISINs by the rule `resolve_isin_via_symbol_history` applies.

    Rows that already carry an ISIN are untouched, and rows with no covering interval stay null.
    """
    _require_columns(actions, ["symbol", "ex_date", "isin"])
    if actions.is_empty():
        return actions
    resolved = resolve_isin_via_symbol_history(actions, prices)["isin"]
    missing = pl.col("isin").is_null() | (pl.col("isin") == "")
    return actions.with_columns(
        isin=pl.when(missing).then(resolved).otherwise(pl.col("isin")).cast(pl.Utf8)
    )


def _row_to_action(row: dict) -> CorporateAction:
    return CorporateAction(
        exchange=row["exchange"],
        symbol=row["symbol"],
        isin=row["isin"],
        company=row.get("company", ""),
        ex_date=row["ex_date"],
        record_date=row.get("record_date"),
        type=row["type"],
        ratio_num=row.get("ratio_num"),
        ratio_den=row.get("ratio_den"),
        cash_amount=row.get("cash_amount"),
        face_value_from=row.get("face_value_from"),
        face_value_to=row.get("face_value_to"),
        raw_subject=row.get("raw_subject", ""),
    )


def _require_columns(df: pl.DataFrame, cols: list[str]) -> None:
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"missing required columns: {missing}")
