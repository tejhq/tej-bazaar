"""One JSON file with the latest day's F&O figures per underlying, for the website's symbol pages.

Holds the strikes around the underlying for the nearest live expiry, every expiry's totals and a
year of daily open interest. The full chain and the history stay in the private bucket.
"""

from __future__ import annotations

from datetime import date, timedelta

import polars as pl

STRIKES_EACH_SIDE = 8
RECENT_DAYS = 20
EXPIRY_COLS = {
    "expiry": "expiry", "fut_settle": "fut_settle", "fut_oi": "fut_oi", "ce_oi": "ce_oi", "pe_oi": "pe_oi",
    "pcr": "pcr_oi", "max_pain": "max_pain", "atm_iv": "atm_iv",
}


def _daily(stats: pl.DataFrame) -> pl.DataFrame:
    """Open interest across every expiry; max pain and IV of the nearest one."""
    return (
        stats.sort(["symbol", "date", "expiry"])
        .group_by(["symbol", "date"], maintain_order=True)
        .agg(
            pl.col("fut_settle").drop_nulls().first(),
            pl.col("fut_oi").sum(),
            pcr=pl.when(pl.col("ce_oi").sum() > 0).then(pl.col("pe_oi").sum() / pl.col("ce_oi").sum()),
            max_pain=pl.col("max_pain").first(),
            atm_iv=pl.col("atm_iv").first(),
        )
    )


def _json(row: dict) -> dict:
    return {
        k: v.isoformat() if isinstance(v, date) else round(v, 4) if isinstance(v, float) else v
        for k, v in row.items()
    }


def _chain(rows: list[dict], spot: float) -> list[dict]:
    legs: dict[float, dict] = {}
    for r in rows:
        traded = (r["contracts"] or 0) > 0
        side = "ce" if r["option_type"][0] == "C" else "pe"
        legs.setdefault(r["strike"], {"ce": None, "pe": None})[side] = _json({
            "oi": r["open_interest"], "oi_change": r["oi_change"],
            "close": r["close"] if traded else None, "iv": r["iv"] if traded else None,
        })
    strikes = sorted(legs)
    atm = min(range(len(strikes)), key=lambda i: abs(strikes[i] - spot))
    near = strikes[max(0, atm - STRIKES_EACH_SIDE) : atm + STRIKES_EACH_SIDE + 1]
    return [{"strike": k, "atm": k == strikes[atm], **legs[k]} for k in near]


def fo_pages(stats: pl.DataFrame, day_rows: pl.DataFrame, day_greeks: pl.DataFrame) -> dict:
    """`stats` spans at least a year; `day_rows` and `day_greeks` are the latest day's contracts."""
    last = stats["date"].max()
    stats = stats.filter(pl.col("date") >= last - timedelta(days=365))
    daily = _daily(stats).partition_by("symbol", as_dict=True)
    today = stats.filter(pl.col("date") == last).sort(["symbol", "expiry"])
    keys = ["symbol", "date", "expiry", "strike", "option_type"]
    options = (
        day_rows.filter(pl.col("date") == last, pl.col("instrument").str.starts_with("OPT"))
        .join(day_greeks.select(*keys, "iv"), on=keys, how="left")
        .partition_by(["symbol", "expiry"], as_dict=True)
    )
    pages = []
    for (symbol,), rows in today.partition_by("symbol", as_dict=True, maintain_order=True).items():
        # An expiry that ends on `last` is over by the time anyone reads the page.
        near = next((r for r in rows.iter_rows(named=True) if r["expiry"] > last and r["strikes"]), None)
        if near is None or (symbol, near["expiry"]) not in options:
            continue
        chain = options[symbol, near["expiry"]].to_dicts()
        spot = next((r["underlying"] for r in chain if r["underlying"]), None) or near["fut_settle"]
        if not spot:
            continue
        days = daily[(symbol,)].drop("symbol")
        pages.append({
            "symbol": symbol,
            "index": near["kind"] == "index",
            "spot": spot,
            "lot": next((r["lot_size"] for r in chain if r["lot_size"]), None),
            "near": _json({k: near[c] for k, c in EXPIRY_COLS.items()}),
            "expiries": [_json({k: r[c] for k, c in EXPIRY_COLS.items()}) for r in rows.iter_rows(named=True)],
            "chain": _chain(chain, spot),
            "days": [_json(r) for r in days.tail(RECENT_DAYS).reverse().iter_rows(named=True)],
            "oi": [[d.isoformat(), oi] for d, oi in days.select("date", "fut_oi").iter_rows()],
        })
    return {"date": last.isoformat(), "symbols": pages}
