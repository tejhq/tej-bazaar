"""Results XBRL instance (in-capmkt, or legacy in-bse-fin) to P&L headline facts per period.

Only non-dimensional duration facts are read. Each distinct (start, end) whose
end is the filing's reporting period end gives one period: the reporting
period itself (a quarter, or a half year for half-yearly filers) and the
year to date where filed. Values are as filed: monetary facts in full rupees
whatever LevelOfRounding says (`decimals` is precision only), EPS and face
value in rupees per share, ratios as plain fractions.
"""

from __future__ import annotations

import math
import re
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from typing import Any

XBRLI = "{http://www.xbrl.org/2003/instance}"

# field -> (kind, concepts in priority order). Formats: indas, bank, nbfc, nonindas.
CONCEPTS: dict[str, tuple[str, tuple[str, ...]]] = {
    "revenue_from_operations": ("money", ("RevenueFromOperations",)),
    "other_income": ("money", ("OtherIncome",)),
    "total_income": ("money", ("Income",)),
    "total_expenses": ("money", ("Expenses", "ExpenditureExcludingProvisionsAndContingencies")),
    "finance_costs": ("money", ("FinanceCosts",)),
    "depreciation": ("money", ("DepreciationDepletionAndAmortisationExpense", "DepreciationAndAmortisationExpense")),
    "exceptional_items": ("money", ("ExceptionalItemsBeforeTax", "ExceptionalItems")),
    "profit_before_tax": ("money", ("ProfitBeforeTax", "ProfitLossFromOrdinaryActivitiesBeforeTax")),
    "tax_expense": ("money", ("TaxExpense",)),
    "profit_after_tax": ("money", ("ProfitLossForPeriod", "ProfitLossForThePeriod")),
    "pat_attributable_to_owners": (
        "money",
        ("ProfitOrLossAttributableToOwnersOfParent", "ProfitLossAfterTaxesMinorityInterestAndShareOfProfitLossOfAssociates"),
    ),
    "basic_eps": (
        "per_share",
        (
            "BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
            "BasicEarningsPerShareAfterExtraordinaryItems",
            "BasicEarningsLossPerShareFromContinuingOperations",
            "BasicEarningsPerShareBeforeExtraordinaryItems",
        ),
    ),
    "diluted_eps": (
        "per_share",
        (
            "DilutedEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
            "DilutedEarningsPerShareAfterExtraordinaryItems",
            "DilutedEarningsLossPerShareFromContinuingOperations",
            "DilutedEarningsPerShareBeforeExtraordinaryItems",
        ),
    ),
    "paid_up_equity_capital": ("money", ("PaidUpValueOfEquityShareCapital",)),
    "face_value": ("per_share", ("FaceValueOfEquityShareCapital",)),
    "interest_earned": ("money", ("InterestEarned",)),
    "interest_expended": ("money", ("InterestExpended",)),
    "operating_profit_before_provisions": ("money", ("OperatingProfitBeforeProvisionAndContingencies",)),
    "provisions": ("money", ("ProvisionsOtherThanTaxAndContingencies",)),
    "impairment_on_financial_instruments": ("money", ("ImpairmentOnFinancialInstruments",)),
    "gross_npa": ("money", ("GrossNonPerformingAssets",)),
    "net_npa": ("money", ("NonPerformingAssets",)),
    "gross_npa_ratio": ("pure", ("PercentageOfGrossNpa",)),
    "net_npa_ratio": ("pure", ("PercentageOfNpa",)),
    "cet1_ratio": ("pure", ("CET1Ratio",)),
    "additional_tier1_ratio": ("pure", ("AdditionalTier1Ratio",)),
    "return_on_assets": ("pure", ("ReturnOnAssets",)),
}
VALUE_FIELDS = list(CONCEPTS)
CONSOLIDATED_ONLY = {"pat_attributable_to_owners"}
LOOKUP = {c: (f, i) for f, (_, cs) in CONCEPTS.items() for i, c in enumerate(cs)}
META = {
    "ISIN": "isin",
    "Symbol": "symbol",
    "NameOfTheCompany": "company",
    "NatureOfReportStandaloneConsolidated": "nature",
    "LevelOfRounding": "level_of_rounding",
    "LevelOfRoundingUsedInFinancialStatements": "level_of_rounding",
    "DescriptionOfPresentationCurrency": "currency",
    "TypeOfCompany": "company_type",
    "TypeOfReportingPeriod": "reporting_period_type",
    "DateOfBoardMeetingWhenFinancialResultsWereApproved": "board_meeting",
    "DateOfStartOfFinancialYear": "fy_start",
}
PERIOD_META = {
    "DateOfStartOfReportingPeriod": "start",
    "DateOfEndOfReportingPeriod": "end",
    "WhetherResultsAreAuditedOrUnaudited": "audited",
}


LEGACY_NS = "in-bse-fin"
LEGACY_CONTEXT = re.compile(r"^(One|Two|Three|Four|Five|Six|Seven|Eight)D$")
# The legacy bank template declares these without a unit, or in INR.
LEGACY_UNIT_QUIRKS = {"net_npa_ratio", "return_on_assets"}
MONEY_CORE = (
    "revenue_from_operations", "total_income", "total_expenses", "interest_earned",
    "profit_before_tax", "profit_after_tax", "basic_eps",
)


class ParseError(ValueError):
    """The instance cannot be read as a financial results XBRL."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


@dataclass
class Period:
    start: date
    end: date
    audited: bool | None = None
    values: dict[str, float] = field(default_factory=dict)
    rank: dict[str, int] = field(default_factory=dict)
    decimals: dict[str, str] = field(default_factory=dict)
    segment_pbt: float | None = None

    @property
    def months(self) -> int:
        return (self.end.year - self.start.year) * 12 + self.end.month - self.start.month + 1


@dataclass
class Parsed:
    meta: dict[str, str]
    periods: list[Period]
    reporting: Period
    flags: list[str]
    taxonomy: str
    concepts: dict[str, str] = field(default_factory=dict)


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _date(s: str | None) -> date | None:
    if not s:
        return None
    try:
        return date.fromisoformat(s.strip()[:10])
    except ValueError:
        return None


def _audited(s: str | None) -> bool | None:
    t = (s or "").lower().replace("-", "").replace(" ", "")
    return True if t == "audited" else False if t == "unaudited" else None


def _measures(el: ET.Element | None) -> list[str]:
    return [] if el is None else [(m.text or "").strip() for m in el.iter(XBRLI + "measure")]


def _unit_kinds(root: ET.Element) -> dict[str, tuple[str, str | None]]:
    """unit id -> (money | per_share | pure | other, currency)."""
    out: dict[str, tuple[str, str | None]] = {}
    for u in root.iter(XBRLI + "unit"):
        uid = u.get("id") or ""
        div = u.find(XBRLI + "divide")
        if div is not None:
            num = _measures(div.find(XBRLI + "unitNumerator"))
            den = _measures(div.find(XBRLI + "unitDenominator"))
            cur = next((n.split(":", 1)[1] for n in num if n.lower().startswith("iso4217:")), None)
            kind = "per_share" if cur and any(d.lower().endswith(":shares") for d in den) else "other"
            out[uid] = (kind, cur)
            continue
        ms = [m.text or "" for m in u.iter(XBRLI + "measure")]
        m = ms[0].strip() if ms else ""
        if m.lower().startswith("iso4217:"):
            out[uid] = ("money", m.split(":", 1)[1])
        elif m.lower().endswith(":pure"):
            out[uid] = ("pure", None)
        else:
            out[uid] = ("other", None)
    return out


def _contexts(root: ET.Element) -> dict[str, tuple[date | None, date | None, bool]]:
    """context id -> (start, end, has_dimensions); instants have no start."""
    out = {}
    for c in root.iter(XBRLI + "context"):
        p = c.find(XBRLI + "period")
        if p is None:
            continue
        dims = any(local(m.tag) in ("explicitMember", "typedMember") for m in c.iter())
        inst = _date(p.findtext(XBRLI + "instant"))
        if inst:
            out[c.get("id") or ""] = (None, inst, dims)
        else:
            out[c.get("id") or ""] = (_date(p.findtext(XBRLI + "startDate")), _date(p.findtext(XBRLI + "endDate")), dims)
    return out


def _num(s: str | None) -> float | None:
    if s is None:
        return None
    t = s.strip().replace(",", "")
    if not t:
        return None
    try:
        return float(t)
    except ValueError:
        return None


def _legacy_spans(
    cids: set[str],
    pmeta: dict[str, dict[str, str]],
    fy_start: date | None,
    listed: list[tuple[date, date]],
    flags: list[str],
) -> dict[str, tuple[date, date]]:
    """Period of each main legacy context.

    Context definitions are missing or wrong in these files, so dates come
    from the filing's own start and end facts, checked against the listing. OneD is the
    reporting quarter and FourD the year to date; when the facts are absent or
    match no listed period, the listing decides.
    """
    end = max(e for _, e in listed)
    ends = {e for _, e in listed}
    quarter = max((p for p in listed if p[1] == end), key=lambda p: p[0])
    full = min((p for p in listed if p[1] == end), key=lambda p: p[0])
    only_annual = quarter == full and (end - full[0]).days > 300
    out: dict[str, tuple[date, date]] = {}
    for cid in sorted(cids):
        pm = pmeta.get(cid, {})
        s, e = _date(pm.get("start")), _date(pm.get("end"))
        if cid == "OneD":
            if (s, e) in listed or only_annual and s and e == end and s >= full[0]:
                out[cid] = (s, e)
            elif only_annual:
                continue
            else:
                out[cid] = quarter
                if s or (e and e != end):
                    flags.append("period_from_listing")
        elif cid == "FourD":
            if s and e and e != end and e not in ends:
                continue
            if s and e == end and (only_annual or (s, e) != quarter):
                out[cid] = (s, e)
            elif full != quarter or only_annual:
                out[cid] = full
            elif fy_start and fy_start < quarter[0] and (quarter[0] - fy_start).days < 300:
                out[cid] = (fy_start, end)
                if s:
                    flags.append("ytd_start_inferred")
        elif s and e:
            out[cid] = (s, e)
    return out


def parse(body: bytes, listed: list[tuple[date, date]] | None = None) -> Parsed:
    """Read one instance. `listed` holds the (start, end) periods the legacy
    listing gives for the file; legacy instances cannot be read without it."""
    try:
        root = ET.fromstring(body)
    except ET.ParseError as e:
        raise ParseError("bad_xml", str(e)) from e
    if local(root.tag) != "xbrl":
        raise ParseError("not_xbrl", local(root.tag))
    ns = next((el.tag.split("}", 1)[0][1:] for el in root if el.get("contextRef")), "")
    legacy = LEGACY_NS in ns and listed is not None
    if not legacy and "sebi.gov.in" not in ns and "in-capmkt" not in ns:
        raise ParseError("unknown_taxonomy", ns)

    units = _unit_kinds(root)
    ctx = _contexts(root)
    meta: dict[str, str] = {}
    pmeta: dict[str, dict[str, str]] = {}
    used: set[str] = set()
    for el in root:
        cid = el.get("contextRef")
        if not cid:
            continue
        n = local(el.tag)
        txt = (el.text or "").strip()
        if n in META and txt:
            meta.setdefault(META[n], txt)
        if n in PERIOD_META and txt:
            pmeta.setdefault(cid, {}).setdefault(PERIOD_META[n], txt)
        if n in LOOKUP:
            used.add(cid)

    flags: list[str] = []
    if legacy:
        if not listed:
            raise ParseError("no_listed_period")
        main = {c for c in used if LEGACY_CONTEXT.match(c)}
        spans = _legacy_spans(main, pmeta, _date(meta.get("fy_start")), listed, flags)
        re_ = max(e for _, e in listed)
        rs = max(s for s, e in listed if e == re_)
    else:
        spans = {}
        for cid, (s, e, dims) in ctx.items():
            pm = pmeta.get(cid, {})
            s2, e2 = _date(pm.get("start")) or s, _date(pm.get("end")) or e
            if not dims and s is not None and s2 and e2:
                spans[cid] = (s2, e2)
        rep_ctx = "OneD" if "OneD" in pmeta else next(iter(pmeta), None)
        if rep_ctx is None:
            raise ParseError("no_reporting_period")
        s, e, _ = ctx.get(rep_ctx, (None, None, True))
        rs, re_ = _date(pmeta[rep_ctx].get("start")) or s, _date(pmeta[rep_ctx].get("end")) or e
        if rs is None or re_ is None:
            raise ParseError("no_reporting_period", rep_ctx)

    periods: dict[tuple[date, date], Period] = {}
    concepts: dict[str, str] = {}
    currencies: Counter[str] = Counter()
    segment: dict[tuple[date, date], float | None] = {}
    for el in root:
        cid = el.get("contextRef")
        n = local(el.tag)
        hit = LOOKUP.get(n)
        if n == "SegmentProfitBeforeTax" and cid in spans:
            segment[spans[cid]] = _num(el.text)
        if not cid or hit is None:
            continue
        f, rank = hit
        quirk = legacy and f in LEGACY_UNIT_QUIRKS
        if (el.get("unitRef") is None and not quirk) or cid not in spans:
            continue
        s, e = spans[cid]
        if e != re_ or s > e:
            continue
        kind = CONCEPTS[f][0]
        ukind, cur = units.get(el.get("unitRef") or "", ("other", None))
        if ukind != kind and not quirk:
            flags.append(f"unit_mismatch:{f}")
            continue
        if cur and not quirk:
            currencies[cur] += 1
        v = _num(el.text)
        if v is None:
            if (el.get("{http://www.w3.org/2001/XMLSchema-instance}nil") or "").lower() != "true":
                flags.append(f"bad_number:{f}")
            continue
        p = periods.get((s, e))
        if p is None:
            p = periods[(s, e)] = Period(s, e, _audited(pmeta.get(cid, {}).get("audited")))
        elif p.audited is None:
            p.audited = _audited(pmeta.get(cid, {}).get("audited"))
        old = p.rank.get(f)
        if old is not None and old < rank:
            continue
        if old == rank and p.values[f] != v:
            flags.append(f"conflict:{f}")
            continue
        p.values[f], p.rank[f], p.decimals[f] = v, rank, el.get("decimals") or ""
        concepts[f] = n

    if legacy:
        blank = [k for k, p in periods.items() if not any(p.values.get(f) for f in MONEY_CORE)]
        if len(blank) < len(periods):
            for k in blank:
                del periods[k]
                flags.append("blank_period_dropped")
        elif blank:
            raise ParseError("all_zero")
    if not periods:
        raise ParseError("no_pl_facts")
    for k, p in periods.items():
        p.segment_pbt = segment.get(k)
    reporting = periods.get((rs, re_))
    if reporting is None:
        reporting = min(periods.values(), key=lambda p: p.months)
        if not legacy:
            flags.append("reporting_period_inferred")
    if (meta.get("nature") or "").lower().startswith("standalone"):
        for p in periods.values():
            for f in CONSOLIDATED_ONLY:
                p.values.pop(f, None)
    if len(currencies) > 1 or (currencies and "INR" not in currencies):
        flags.append("non_inr:" + "/".join(sorted(currencies)))
    ordered = sorted(periods.values(), key=lambda p: (p.months, p.start))
    return Parsed(meta=meta, periods=ordered, reporting=reporting, flags=sorted(set(flags)), taxonomy=ns, concepts=concepts)


def detect_format(parsed: Parsed) -> str:
    v = parsed.reporting.values
    if "interest_expended" in v or "provisions" in v or "operating_profit_before_provisions" in v:
        return "bank"
    if "interest_earned" in v or "impairment_on_financial_instruments" in v:
        return "nbfc"
    return "indas"


def bank_total_flags(p: Period) -> list[str]:
    """`segment_pbt_mismatch` when a bank's filed profit before tax contradicts its own segment total."""
    pbt, seg = p.values.get("profit_before_tax"), p.segment_pbt
    if pbt is not None and seg and abs(seg - pbt) > 0.25 * max(abs(seg), abs(pbt)):
        return ["segment_pbt_mismatch"]
    return []


def sanity_flags(v: dict[str, Any]) -> list[str]:
    """Scale and consistency checks on one output row (EPS vs earnings per share, ratios)."""
    out = []
    shares = None
    pu, fv = v.get("paid_up_equity_capital"), v.get("face_value")
    if pu and fv and pu > 0 and fv > 0:
        shares = pu / fv
    earn = v.get("pat_attributable_to_owners")
    if earn == 0 and v.get("profit_after_tax"):
        out.append("owners_pat_zero")
        earn = None
    if earn is None:
        earn = v.get("profit_after_tax")
    pat, pbt = v.get("profit_after_tax"), v.get("profit_before_tax")
    if pat in (1.0, 1000.0) and pbt is not None and abs(pbt - (v.get("tax_expense") or 0)) > 100_000:
        out.append("pat_placeholder")
    eps = v.get("basic_eps")
    if shares and earn and eps and abs(eps) >= 0.05 and abs(earn) > 0:
        r = (earn / shares) / eps
        if r <= 0:
            out.append("eps_sign")
        else:
            lg = math.log10(r)
            if any(abs(lg - k) < 0.35 or abs(lg + k) < 0.35 for k in (2, 3, 5, 6, 7)):
                out.append("scale_suspect")
            elif not 0.5 <= r <= 2:
                out.append("eps_mismatch")
    for f in ("gross_npa_ratio", "net_npa_ratio", "cet1_ratio", "additional_tier1_ratio", "return_on_assets"):
        x = v.get(f)
        if x is not None and abs(x) > 1:
            out.append(f"ratio_as_percent:{f}")
    if fv is not None and not 0 < fv <= 1000:
        out.append("face_value_odd")
    return out
