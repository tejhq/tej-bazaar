"""Normalizers from NSE raw responses to the event schemas in `store`."""

from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime
from typing import Any

import polars as pl

from pipeline.events import store

_NULLS = {"", "-", "--", ".", "null", "none", "nan", "nil", "na", "n.a.", "n/a", "not available", "not applicable", "not disc."}
_DATE_FMTS = ("%d-%b-%Y", "%d-%B-%Y", "%Y-%m-%d", "%d-%m-%Y", "%d-%b-%y", "%d/%m/%Y")
_TS_FMTS = ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M", "%d-%b-%Y %H-%M", "%d-%b-%Y %H-%M-%S", "%Y-%m-%d %H:%M:%S")

# Intraday HFT and quant prop desks that dominate NSE bulk deals. Matched as a
# prefix of `client_norm`.
PROP_CLIENTS = (
    "ALPHAGREP SECURITIES",
    "BLITZQUANT RESEARCH",
    "CLT RESEARCH TECH",
    "DOLAT CAPITAL MARKET",
    "GRAVITON RESEARCH CAPITAL",
    "HRTI PVT LTD",
    "IMC INDIA SECURITIES",
    "IRAGE BROKING SERVICES",
    "JUMP TRADING FINANCIAL INDIA",
    "JUNOMONETA FINSOL",
    "MATHISYS ADVISORS",
    "MATHISYS QUANTCAP",
    "MICROCURVES TRADING",
    "MUSIGMA SECURITIES",
    "NK SECURITIES RESEARCH",
    "QE SECURITIES",
    "QICAP MARKETS",
    "QUADEYE SECURITIES",
    "SILVERLEAF CAPITAL SERVICES",
    "TOWER RESEARCH CAPITAL MARKETS INDIA",
    "XTX MARKETS",
)


def txt(v: Any) -> str | None:
    if v is None:
        return None
    s = " ".join(str(v).split())
    return None if s.lower() in _NULLS else s


def name(v: Any) -> str | None:
    """Party name with trailing filler punctuation removed ("KANODIA ." -> "KANODIA")."""
    s = txt(v)
    if s is None:
        return None
    s = re.sub(r"[\s.,;:\-]+$", "", s)
    return s or None


def num(v: Any) -> float | None:
    s = txt(v)
    if s is None:
        return None
    try:
        return float(s.replace(",", ""))
    except ValueError:
        return None


def whole(v: Any) -> int | None:
    f = num(v)
    return None if f is None else int(round(f))


def day(v: Any) -> date | None:
    s = txt(v)
    if s is None:
        return None
    s = s.split(" ")[0].title()
    for f in _DATE_FMTS:
        try:
            return datetime.strptime(s, f).date()
        except ValueError:
            pass
    return None


def stamp(v: Any) -> datetime | None:
    s = txt(v)
    if s is None:
        return None
    s = s.replace(", ", " ").title()
    for f in _TS_FMTS:
        try:
            return datetime.strptime(s, f)
        except ValueError:
            pass
    d = day(s)
    return datetime(d.year, d.month, d.day) if d else None


def norm_client(name: str | None) -> str | None:
    if name is None:
        return None
    s = re.sub(r"[^A-Z0-9& ]+", " ", name.upper())
    s = re.sub(r"\bLIMITED\b", "LTD", s)
    s = re.sub(r"\bPRIVATE\b", "PVT", s)
    s = " ".join(s.split())
    return s or None


def is_prop(norm: str | None) -> bool:
    return bool(norm) and norm.startswith(PROP_CLIENTS)


def side_of(v: str | None) -> str | None:
    s = (v or "").strip().upper()
    if s in ("BUY", "B"):
        return "BUY"
    if s in ("SELL", "S"):
        return "SELL"
    return None


def json_rows(body: bytes) -> list[dict[str, Any]]:
    x = json.loads(body.decode("utf-8", errors="replace"))
    if isinstance(x, dict):
        x = x.get("data") or []
    return [r for r in x if isinstance(r, dict)]


# Deals


def deals_csv(body: bytes, deal_type: str) -> pl.DataFrame:
    """historicalOR CSV export or the nsearchives bulk.csv/block.csv."""
    text = body.decode("utf-8-sig", errors="replace")
    rows = []
    for r in csv.DictReader(io.StringIO(text)):
        r = {" ".join((k or "").split()).lower(): v for k, v in r.items() if k}
        client = name(r.get("client name"))
        norm = norm_client(client)
        qty = whole(r.get("quantity traded"))
        price = num(r.get("trade price / wght. avg. price"))
        rows.append(
            {
                "date": day(r.get("date")),
                "symbol": txt(r.get("symbol")),
                "deal_type": deal_type,
                "client": client,
                "client_norm": norm,
                "side": side_of(r.get("buy / sell") or r.get("buy/sell")),
                "qty": qty,
                "price": price,
                "value": qty * price if qty is not None and price is not None else None,
                "remarks": txt(r.get("remarks")),
                "is_prop": is_prop(norm),
            }
        )
    rows = [r for r in rows if r["date"] and r["symbol"]]
    return store.frame("deals", rows)


# Insider


def _price(value: float | None, qty: int | None) -> float | None:
    if not value or not qty:
        return None
    return round(value / qty, 4)


def pit_legacy(body: bytes) -> pl.DataFrame:
    """`/api/corporates-pit` rows, Dec 2015 to 2026-04-30."""
    rows = []
    for r in json_rows(body):
        qty = whole(r.get("secAcq"))
        value = num(r.get("secVal"))
        txn = txt(r.get("tdpTransactionType"))
        pid = txt(r.get("pid"))
        rows.append(
            {
                "broadcast_at": stamp(r.get("date")),
                "symbol": txt(r.get("symbol")),
                "isin": None,
                "person": name(r.get("acqName")),
                "category": txt(r.get("personCategory")),
                "security_type": txt(r.get("secType")),
                "txn_type": txn,
                "side": side_of(txn),
                "mode": txt(r.get("acqMode")),
                "qty": qty,
                "value": value,
                "price": _price(value, qty),
                "pre_qty": whole(r.get("befAcqSharesNo")),
                "pre_pct": num(r.get("befAcqSharesPer")),
                "post_qty": whole(r.get("afterAcqSharesNo")),
                "post_pct": num(r.get("afterAcqSharesPer")),
                "trade_from": day(r.get("acqfromDt")),
                "trade_to": day(r.get("acqtoDt")),
                "intimated_on": day(r.get("intimDt")),
                "exchange": txt(r.get("exchange")),
                "filing_id": pid,
                "record_id": txt(r.get("did")) or pid,
                "submission": "Original",
                "source": "pit",
            }
        )
    return store.frame("insider", [r for r in rows if r["record_id"]])


def pitgg_listing(body: bytes) -> list[dict[str, Any]]:
    """`/api/corporates-pit-gg` filings: one dict per filing with the fields the XBRL lacks."""
    out = []
    for r in json_rows(body):
        app = txt(r.get("appId"))
        if not app:
            continue
        out.append(
            {
                "filing_id": app,
                "symbol": txt(r.get("symbol")),
                "broadcast_at": stamp(r.get("broadcastDateTime")) or stamp(r.get("exchdisstime")),
                "submission": txt(r.get("typeOfSubmission")) or "Original",
                "xml": txt(r.get("xmlFileName")),
                "ixbrl": txt(r.get("ixbrl")),
            }
        )
    return out


def pit_filing_rows(filing: dict[str, Any], facts: dict[str, Any]) -> list[dict[str, Any]]:
    """Insider rows for one `-gg` filing from its parsed XBRL facts."""
    top = facts["top"]
    rows = []
    for i, f in enumerate(facts["rows"], start=1):
        qty = whole(f.get("qty"))
        value = num(f.get("value"))
        txn = txt(f.get("txn_type"))
        rows.append(
            {
                "broadcast_at": filing["broadcast_at"],
                "symbol": filing["symbol"] or txt(top.get("symbol")),
                "isin": txt(top.get("isin")),
                "person": name(f.get("person")),
                "category": txt(f.get("category")),
                "security_type": txt(f.get("security_type")),
                "txn_type": txn,
                "side": side_of(txn),
                "mode": txt(f.get("mode")),
                "qty": qty,
                "value": value,
                "price": _price(value, qty),
                "pre_qty": whole(f.get("pre_qty")),
                "pre_pct": f.get("pre_pct"),
                "post_qty": whole(f.get("post_qty")),
                "post_pct": f.get("post_pct"),
                "trade_from": day(f.get("trade_from")),
                "trade_to": day(f.get("trade_to")),
                "intimated_on": day(f.get("intimated_on")),
                "exchange": txt(f.get("exchange")),
                "filing_id": filing["filing_id"],
                "record_id": f"{filing['filing_id']}:{f.get('n') or i}",
                "submission": filing["submission"],
                "source": "pit_xbrl",
            }
        )
    return rows


# SAST


def _reg(v: Any) -> str | None:
    s = txt(v)
    if s is None:
        return None
    m = re.search(r"(\d+\s*\(\s*\d+\s*\))", s)
    return re.sub(r"\s+", "", m.group(1)) if m else s


def sast_reg29(body: bytes) -> pl.DataFrame:
    """`/api/corporate-sast-reg29` company and acquirer filings."""
    rows = []
    for r in json_rows(body):
        kind = (txt(r.get("acqSaleType")) or "").lower()
        acq_q, sale_q = whole(r.get("noOfShareAcq")), whole(r.get("noOfShareSale"))
        acq_p, sale_p = num(r.get("totAcqShare")), num(r.get("totSaleShare"))
        if kind == "acquisition":
            side, qty, pct = "BUY", acq_q, acq_p
        elif kind in ("sale", "disposal"):
            side, qty, pct = "SELL", sale_q, sale_p
        else:
            side = None
            qty = acq_q if acq_q else sale_q
            pct = acq_p if acq_q else sale_p
        span = (txt(r.get("acquirerDate")) or "").split(" to ")
        promo = txt(r.get("promoterType"))
        rows.append(
            {
                "broadcast_at": stamp(r.get("timestamp")) or stamp(r.get("time")),
                "symbol": txt(r.get("symbol")),
                "acquirer": name(r.get("acquirerName")),
                "is_promoter": None if promo is None else promo.upper() == "Y",
                "regulation": _reg(r.get("regType")),
                "mode": txt(r.get("acquisitionMode")),
                "side": side,
                "qty": qty,
                "pct": pct,
                "post_qty": whole(r.get("noOfShareAft")),
                "post_pct": num(r.get("totAftShare")),
                "trade_from": day(span[0]),
                "trade_to": day(span[-1]),
                "filing_id": txt(r.get("application_no")),
                "source": "reg29",
            }
        )
    return store.frame("sast", rows)


def _sdd_side(t: str | None) -> str | None:
    s = (t or "").lower()
    if s.startswith("acqui"):
        return "BUY"
    if s.startswith("sale") or "invocation" in s:
        return "SELL"
    return None


def sast_sdd(body: bytes) -> pl.DataFrame:
    """`/api/corporate-shareholding-disclosure?type=reg29`, depository system-driven disclosures."""
    rows = []
    for r in json_rows(body):
        t = txt(r.get("transactionType"))
        rows.append(
            {
                "broadcast_at": stamp(r.get("ddmDroadcastDate")) or stamp(r.get("broadcastDateTime")),
                "symbol": txt(r.get("symbol")),
                "acquirer": name(r.get("promoterName")),
                "is_promoter": True,
                "regulation": _reg(r.get("regType")),
                "mode": t,
                "side": _sdd_side(t),
                "qty": whole(r.get("nosharesAcquired")),
                "pct": num(r.get("persharesAcquired")),
                "post_qty": whole(r.get("nosharesAfterAcq")),
                "post_pct": num(r.get("persharesAfterAcq")),
                "trade_from": day(r.get("creditDateFrom") or r.get("creditDate")),
                "trade_to": day(r.get("creditDateTo") or r.get("creditDateFrom")),
                "filing_id": txt(r.get("seqNum")) or txt(r.get("mstrSeqNum")),
                "source": "sdd",
            }
        )
    return store.frame("sast", rows)


# Pledges


def pledges(body: bytes) -> pl.DataFrame:
    """`/api/corporate-pledgedata-sast3132` Reg 31(1)/(2) encumbrance events."""
    rows = []
    for r in json_rows(body):
        rows.append(
            {
                "broadcast_at": stamp(r.get("broadcastdate")) or stamp(r.get("sysTime")),
                "symbol": txt(r.get("symbol")),
                "promoter": name(r.get("promoterName")),
                "lender": name(r.get("eventDetailsEntity")),
                "event": txt(r.get("eventDetailsType")),
                "encumbrance_type": txt(r.get("eventDetailsTypeEncumb")),
                "qty": whole(r.get("eventDetailsHolding")),
                "pre_pct": num(r.get("encumbPerc")),
                "post_pct": num(r.get("postEventHoldingPerc")),
                "event_date": day(r.get("eventDetailsFromDate")),
                "filing_id": txt(r.get("seqId")),
            }
        )
    return store.frame("pledges", [r for r in rows if r["filing_id"]])
