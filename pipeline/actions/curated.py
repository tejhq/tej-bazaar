"""Exchange rows corrected from a sourced list, `curated.csv`.

NSE filed many 2010 to 2019 demergers as "Scheme Of Arrangement", the same words it uses for
amalgamations and capital reductions, and published no row at all for some ETF unit splits. The
text cannot settle the type, so each event here was checked against a public source by hand.

`symbol` is the symbol on the NSE row, which can be a later name than the one that traded;
`traded_symbol` names the older one where the ISIN does not link the two. `basis` picks the ex-date
price for a demerger: empty applies the usual open rule, `close` is for dates whose open was not a
discovered price, and `open` accepts an open the close strayed far from.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from functools import cache
from pathlib import Path

import polars as pl

from pipeline.actions.schema import ACTION_SCHEMA

CURATED_PATH = Path(__file__).with_name("curated.csv")
# Rows NSE filed under another company, moved to the one the notice names:
# https://dhunseritea.com/wp-content/uploads/2021/06/Notice-of-Postal-Ballot.pdf
MISFILED = {
    ("DVL", date(2021, 8, 5), "bonus"): {
        "symbol": "DTIL", "isin": "INE341R01014", "company": "Dhunseri Tea & Industries Limited",
    },
}
CURATED_NOTE = "Added from a published notice; no row in the exchange corporate actions feed"


@dataclass(frozen=True)
class Curated:
    symbol: str
    ex_date: date
    type: str
    basis: str
    traded_symbol: str
    face_value_from: float | None
    face_value_to: float | None
    new_company: str
    terms: str
    source: str

    @property
    def raw_subject(self) -> str:
        return (
            f"{CURATED_NOTE}: Face Value Split From Rs {self.face_value_from:g} "
            f"To Rs {self.face_value_to:g} ({self.source})"
        )


@cache
def load_curated(path: Path = CURATED_PATH) -> dict[tuple[str, date], Curated]:
    out: dict[tuple[str, date], Curated] = {}
    with path.open(newline="") as f:
        for r in csv.DictReader(f):
            c = Curated(
                symbol=r["symbol"],
                ex_date=date.fromisoformat(r["ex_date"]),
                type=r["type"],
                basis=r["basis"],
                traded_symbol=r["traded_symbol"],
                face_value_from=float(r["face_value_from"]) if r["face_value_from"] else None,
                face_value_to=float(r["face_value_to"]) if r["face_value_to"] else None,
                new_company=r["new_company"],
                terms=r["terms"],
                source=r["source"],
            )
            if (c.symbol, c.ex_date) in out:
                raise ValueError(f"duplicate curated action {c.symbol} {c.ex_date}")
            out[c.symbol, c.ex_date] = c
    return out


def is_curated(raw_subject: str | None) -> bool:
    return bool(raw_subject) and raw_subject.startswith(CURATED_NOTE)


def curated_types(exchange: str, symbol: str, ex_date: date, kind: str) -> list[str]:
    """Types an exchange row stands for: its own, or `demerger` when the list says so.

    A line that also declares a dividend keeps that row and gains a demerger row.
    """
    c = load_curated().get((symbol, ex_date)) if exchange == "NSE" else None
    if c is None or c.type != "demerger" or kind == "demerger":
        return [kind]
    return ["dividend", "demerger"] if kind == "dividend" else ["demerger"]


def refiled(exchange: str, symbol: str, ex_date: date, kind: str) -> dict[str, str]:
    """Company fields to overwrite when the exchange filed the row under the wrong company."""
    return MISFILED.get((symbol, ex_date, kind), {}) if exchange == "NSE" else {}


def curated_split_rows(year: int) -> list[dict]:
    """Action rows for the listed splits of `year`, which the exchange feed lacks."""
    return [
        dict.fromkeys(ACTION_SCHEMA)
        | {
            "exchange": "NSE",
            "symbol": c.symbol,
            "company": c.symbol,
            "ex_date": c.ex_date,
            "type": "split",
            "face_value_from": c.face_value_from,
            "face_value_to": c.face_value_to,
            "raw_subject": c.raw_subject,
        }
        for c in load_curated().values()
        if c.type == "split" and c.ex_date.year == year
    ]


def curated_dates() -> Iterable[tuple[str, date]]:
    """(symbol, ex_date) of every listed event, under each symbol it can appear as."""
    for c in load_curated().values():
        yield c.symbol, c.ex_date
        if c.traded_symbol:
            yield c.traded_symbol, c.ex_date


def with_price_basis(actions: pl.DataFrame) -> pl.DataFrame:
    """Add `basis` and `filed_symbol`, and move rows with a `traded_symbol` onto that series.

    For the adjustment step only; published rows keep the exchange's symbol and ISIN.
    """
    events = pl.DataFrame(
        [
            {"exchange": "NSE", "symbol": c.symbol, "ex_date": c.ex_date, "type": c.type,
             "basis": c.basis or None, "_traded": c.traded_symbol or None}
            for c in load_curated().values()
        ],
        schema={"exchange": pl.Utf8, "symbol": pl.Utf8, "ex_date": pl.Date, "type": pl.Utf8,
                "basis": pl.Utf8, "_traded": pl.Utf8},
    )
    out = actions.join(events, on=["exchange", "symbol", "ex_date", "type"], how="left", maintain_order="left")
    return out.with_columns(
        filed_symbol=pl.col("symbol"),
        symbol=pl.coalesce("_traded", "symbol"),
        isin=pl.when(pl.col("_traded").is_null()).then("isin"),
    ).drop("_traded")


__all__ = [
    "CURATED_NOTE", "Curated", "curated_dates", "curated_split_rows", "curated_types",
    "is_curated", "load_curated", "refiled", "with_price_basis",
]
