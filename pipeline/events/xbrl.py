"""PIT Reg 7 XBRL and iXBRL parsing.

Two taxonomies: `in-capmkt` (legacy filings, top context `OneI`, percentages
already in percent) and `in-bse-co` (from May 2026, top context `MainI`,
percentages as fractions in the XML). The iXBRL page shows the same facts
inline; its percentages are displayed in percent with `scale='-2'`.
"""

from __future__ import annotations

import html
import re
from typing import Any

_FIELDS = {
    "NameOfThePerson": "person",
    "CategoryOfPerson": "category",
    "TypeOfInstrument": "security_type",
    "SecuritiesAcquiredOrDisposedTransactionType": "txn_type",
    "ModeOfAcquisitionOrDisposal": "mode",
    "SecuritiesAcquiredOrDisposedNumberOfSecurity": "qty",
    "SecuritiesAcquiredOrDisposedValueOfSecurity": "value",
    "SecuritiesHeldPriorToAcquisitionOrDisposalNumberOfSecurity": "pre_qty",
    "SecuritiesHeldPriorToAcquisitionOrDisposalPercentageOfShareholding": "pre_pct",
    "SecuritiesHeldPostAcquistionOrDisposalNumberOfSecurity": "post_qty",
    "SecuritiesHeldPostAcquistionOrDisposalPercentageOfShareholding": "post_pct",
    "DateOfAllotmentAdviceOrAcquisitionOfSharesOrSaleOfSharesSpecifyFromDate": "trade_from",
    "DateOfAllotmentAdviceOrAcquisitionOfSharesOrSaleOfSharesSpecifyToDate": "trade_to",
    "DateOfIntimationToCompany": "intimated_on",
    "ExchangeOnWhichTheTradeWasExecuted": "exchange",
}
_TOP = {
    "ISINCode": "isin",
    "ISIN": "isin",
    "Symbol": "symbol",
    "NSESymbol": "symbol",
    "RevisedFilling": "revised",
}
_PCT = ("pre_pct", "post_pct")

_XML_FACT = re.compile(
    r'<(in-bse-co|in-capmkt):(\w+)\b[^>]*?contextRef="([^"]+)"[^>]*>([^<]*)<', re.S
)
_IX_FACT = re.compile(
    r"<ix:(nonNumeric|nonFraction)\b([^>]*)>(.*?)</ix:\1>", re.S | re.I
)
_ATTR = re.compile(r"""(\w+)\s*=\s*['"]([^'"]*)['"]""")


class XbrlParseError(ValueError):
    """File is not a PIT XBRL instance or carries no disclosure rows."""


def _to_float(s: str) -> float | None:
    s = s.replace(",", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


def _shape(facts: dict[str, dict[str, str]], top_ids: tuple[str, ...]) -> tuple[dict, dict]:
    top: dict[str, str] = {}
    for c in top_ids:
        top.update(facts.pop(c, {}))
    return top, facts


def _order(ctx: str) -> int:
    m = re.search(r"(\d+)\D*$", ctx)
    return int(m.group(1)) if m else 0


def _assemble(top_raw: dict[str, str], ctx_facts: dict[str, dict[str, Any]]) -> dict[str, Any]:
    top = {_TOP[k]: v for k, v in top_raw.items() if k in _TOP}
    rows = []
    for ctx in sorted(ctx_facts, key=_order):
        f = ctx_facts[ctx]
        if "person" not in f and "qty" not in f:
            continue
        f["n"] = _order(ctx)
        rows.append(f)
    if not rows:
        raise XbrlParseError("no disclosure rows")
    return {"top": top, "rows": rows}


def parse_xml(body: bytes) -> dict[str, Any]:
    text = body.decode("utf-8", errors="replace")
    raw: dict[str, dict[str, str]] = {}
    taxonomy = None
    for m in _XML_FACT.finditer(text):
        taxonomy = taxonomy or m.group(1)
        raw.setdefault(m.group(3), {})[m.group(2)] = html.unescape(m.group(4)).strip()
    if not raw:
        raise XbrlParseError("no in-bse-co or in-capmkt facts")
    top, rest = _shape(raw, ("MainI", "OneI"))
    scale = 100.0 if taxonomy == "in-bse-co" else 1.0
    ctx_facts: dict[str, dict[str, Any]] = {}
    for ctx, facts in rest.items():
        row: dict[str, Any] = {}
        for k, v in facts.items():
            if k in _FIELDS:
                row[_FIELDS[k]] = v
        for p in _PCT:
            if p in row:
                f = _to_float(row[p])
                row[p] = None if f is None else round(f * scale, 6)
        ctx_facts[ctx] = row
    return _assemble(top, ctx_facts)


def parse_ixbrl(body: bytes) -> dict[str, Any]:
    text = body.decode("utf-8", errors="replace")
    raw: dict[str, dict[str, str]] = {}
    pct_scale: dict[tuple[str, str], int] = {}
    for m in _IX_FACT.finditer(text):
        attrs = dict(_ATTR.findall(m.group(2)))
        name = attrs.get("name", "")
        ctx = attrs.get("contextRef")
        if ":" not in name or not ctx:
            continue
        local = name.split(":", 1)[1]
        val = html.unescape(re.sub(r"<[^>]+>", "", m.group(3))).strip()
        fmt = attrs.get("format", "")
        if "datedaymonthyear" in fmt:
            dm = re.match(r"(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})", val)
            if dm:
                val = f"{dm.group(3)}-{int(dm.group(2)):02d}-{int(dm.group(1)):02d}"
        if attrs.get("sign") == "-" and m.group(1).lower() == "nonfraction":
            val = "-" + val
        raw.setdefault(ctx, {})[local] = val
        if "scale" in attrs:
            pct_scale[(ctx, local)] = int(attrs["scale"])
    if not raw:
        raise XbrlParseError("no inline facts")
    top, rest = _shape(raw, ("MainI", "OneI"))
    ctx_facts: dict[str, dict[str, Any]] = {}
    for ctx, facts in rest.items():
        row: dict[str, Any] = {}
        for k, v in facts.items():
            if k not in _FIELDS:
                continue
            key = _FIELDS[k]
            if key in _PCT:
                f = _to_float(v)
                sc = pct_scale.get((ctx, k), -2)
                v = None if f is None else round(f * 10 ** (sc + 2), 6)
            row[key] = v
        ctx_facts[ctx] = row
    return _assemble(top, ctx_facts)
