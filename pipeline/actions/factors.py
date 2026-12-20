"""Per-event adjustment factor computation.

Given one CorporateAction, compute the multiplier that, applied to all
prices BEFORE the action's ex_date, makes the pre-action price series
comparable to the post-action series.

Factor conventions:
    * `factor < 1`: pre-action prices are scaled down (forward split, bonus,
      dividend, etc.). This is the common case.
    * `factor > 1`: pre-action prices are scaled up (reverse split /
      consolidation).
    * `factor == 1.0`: no price impact (AGM, buyback, merger, rights v1).

Demergers are priced from the market, not the announcement: see
`demerger_factor`.

Cumulative back-adjustment is the running product of these factors, applied
in reverse chronological order. See `pipeline.actions.back_adjust`.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from pipeline.actions.schema import CorporateAction

DEMERGER_MIN_FACTOR = 0.02
DEMERGER_MAX_FACTOR = 0.99
DEMERGER_NOISE_SIGMAS = 2.5
DEMERGER_MAX_OPEN_CLOSE_LOG = 0.25
DEMERGER_DEEP_FACTOR = 0.3


def compute_factor(action: CorporateAction, prev_close: float | None = None) -> float:
    """Return the adjustment factor for a single corporate action.

    `prev_close` is the close on the trading day immediately preceding the
    ex_date. Required for dividend factor; ignored for ratio-based actions.
    When required data is missing, returns 1.0 (action passes through
    without adjustment, raw_subject preserved for manual review).
    """
    t = action.type

    if t == "split":
        fv_from = action.face_value_from
        fv_to = action.face_value_to
        if fv_from is None or fv_to is None or fv_from <= 0:
            return 1.0
        f = fv_to / fv_from
        # A row can announce a bonus and a split together; both move the price.
        n, d = action.ratio_num, action.ratio_den
        if n is not None and d is not None and n + d > 0:
            f *= d / (n + d)
        return f

    if t == "bonus":
        n = action.ratio_num
        d = action.ratio_den
        if n is None or d is None or n + d <= 0:
            return 1.0
        return d / (n + d)

    if t == "dividend":
        cash = action.cash_amount
        if cash is None or prev_close is None or prev_close <= 0:
            return 1.0
        adj = (prev_close - cash) / prev_close
        # Defensive: dividends shouldn't exceed close price; clamp to (0, 1]
        if adj <= 0 or not math.isfinite(adj):
            return 1.0
        return adj

    # rights, buyback, agm, merger, other -> no adjustment. Demerger is
    # priced by demerger_factor from the ex-date session, 1.0 here.
    return 1.0


@dataclass(frozen=True)
class DemergerDecision:
    factor: float
    status: str
    reason: str


def demerger_factor(
    prev_close: float | None,
    ex_open: float | None,
    ex_close: float | None,
    gap_sigma: float | None,
    other_factor: float = 1.0,
) -> DemergerDecision:
    """Factor for a demerger, `ex_open / prev_close`.

    The ex-date open is the price the market set for the parent without the
    spun-off business: NSE's special pre-open session discovers exactly this
    price, and before that session existed the normal pre-open did the same
    job. So `prev_close - ex_open` is V, the value per parent share that left.
    `other_factor` is the product of other actions on the same ex date
    (a dividend), taken out so it is not counted twice.

    Skips (factor 1.0) when a price is missing, when the gap is within the
    stock's own opening noise, when the factor is out of range, or when the
    close disagrees with the open by more than a circuit band.
    """
    if not prev_close or not ex_open or prev_close <= 0 or ex_open <= 0:
        return DemergerDecision(1.0, "skipped", "no_price")
    if not other_factor or other_factor <= 0:
        other_factor = 1.0
    f = ex_open / (prev_close * other_factor)
    if not math.isfinite(f):
        return DemergerDecision(1.0, "skipped", "no_price")
    if f >= 1.0:
        return DemergerDecision(1.0, "skipped", "no_drop")
    noise = DEMERGER_NOISE_SIGMAS * gap_sigma if gap_sigma and math.isfinite(gap_sigma) else 0.0
    if f > min(DEMERGER_MAX_FACTOR, 1.0 - noise):
        return DemergerDecision(1.0, "skipped", "within_noise")
    if f < DEMERGER_MIN_FACTOR:
        return DemergerDecision(1.0, "skipped", "implausible_factor")
    if ex_close and ex_close > 0 and abs(math.log(ex_close / ex_open)) > DEMERGER_MAX_OPEN_CLOSE_LOG:
        return DemergerDecision(1.0, "skipped", "open_close_disagree")
    flags = []
    if gap_sigma is None or not math.isfinite(gap_sigma):
        flags.append("no_noise_history")
    if f < DEMERGER_DEEP_FACTOR:
        flags.append("deep")
    return DemergerDecision(f, "adjusted", ",".join(flags))


def needs_prev_close(action: CorporateAction) -> bool:
    """Does this action's factor require a prev_close lookup?"""
    return action.type == "dividend" and action.cash_amount is not None
