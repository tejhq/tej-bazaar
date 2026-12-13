"""Parse `pdftotext -layout` text of an NSE Indices press release into change events.

Handles the table layout used since 1998 (name only until about 2013, then
name plus symbol), per-section effective dates, footnoted amendments, and the
prose layout used for demergers since 2023 (dummy symbol inclusion, later
exclusion of the listed entity, with an index-name table).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import date, datetime

from pipeline.indices.catalog import canon_index

MONTHS = "January|February|March|April|May|June|July|August|September|October|November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec"
DATE_RE = rf"(?:(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday),?\s+)?(?:({MONTHS})\.?\s+(\d{{1,2}})(?:st|nd|rd|th)?,?\s*(\d{{4}})|(\d{{1,2}})(?:st|nd|rd|th)?[\s-]+({MONTHS})[,\s-]+(\d{{4}}))"
EFF_RE = re.compile(rf"(?:effective\s+(?:from|on|date)?\s*:?\s*|w\.?\s?e\.?\s?f\.?\s*(?:from\s+)?|with effect from\s+){DATE_RE}", re.I)
SYM = r"[A-Z0-9][A-Z0-9&\-]{0,19}"
QUOTE = "[“”\"'‘’]?"
_STOP_LINE = re.compile(r"^\s*(About (NSE|National Stock|IISL|India Index|NSE Indices)|For further|Media Contact|For more information)", re.I)
_HEADING = re.compile(r"^\s*(?:[A-Z]\.\s*)?(?:\(?(?:\d{1,2}|[a-z]|[ivx]{1,4})\s*[\).]|[A-Z]\.\d{1,2}\)?|\d{1,2}\.\d{1,2}\)?|[A-Z]\.)\s+(.+?)\s*$")
_ROW_SYM = re.compile(rf"^\s*(\d{{1,3}})\.?\s+(.+?)\s{{2,}}({SYM})\s*(\*+.*)?$")
_ROW_SYM_DATE = re.compile(rf"^\s*(\d{{1,3}})\.?\s+(.+?)\s{{2,}}({SYM})\s{{2,}}({DATE_RE})\s*$")
_ROW_SYM_TIGHT = re.compile(rf"^\s*(\d{{1,3}})\.?\s+(.+?(?:Ltd\.?|Limited|\)))\s({SYM})\s*()$")
_ROW_NAME = re.compile(r"^\s*(\d{1,3})\.?\s+(\S.*?)\s*$")
_BARE_INDEX = re.compile(r"(?:S&P\s+)?(?:CNX|Nifty)\b[\w &\-]*?\s(?:Index|Indices)\s*:?", re.I)
_FOOTNOTE_DATE = re.compile(r"earlier|proposed|instead|announced|previously|was to be", re.I)


@dataclass(frozen=True)
class ReleaseEvent:
    release: str
    release_date: date | None
    effective: date | None
    index: str
    action: str
    symbol: str
    name: str
    kind: str
    note: str = ""


def parse_date(m: re.Match) -> date | None:
    g = m.groups()[-6:]
    mon, day, year = (g[0], g[1], g[2]) if g[0] else (g[4], g[3], g[5])
    mon = mon[:3].title()
    try:
        return datetime.strptime(f"{mon} {int(day)} {year}", "%b %d %Y").date()
    except ValueError:
        return None


def find_dates(text: str) -> list[date]:
    out = []
    for m in EFF_RE.finditer(text):
        d = parse_date(m)
        if d:
            out.append(d)
    return out


def _clean_name(s: str) -> str:
    s = re.sub(r"\*+", "", s)
    return re.sub(r"\s+", " ", s).strip(" .,;")


def _is_header_row(s: str) -> bool:
    return bool(re.search(r"Sr\.?\s*No|Company Name|Index Name|^Symbol$", s, re.I))


def _index_list(lines: list[str]) -> list[str]:
    """Indices named in `Sr. No. | Index Name` tables."""
    out, on = [], False
    for line in lines:
        if re.search(r"Index\s+Name", line, re.I):
            on = True
            continue
        if not on:
            continue
        m = re.match(r"^\s*\d{1,3}\.?\s+(.+?)\s*$", line)
        if m:
            c = canon_index(m.group(1))
            if c and c not in out:
                out.append(c)
        elif line.strip() and not re.match(r"^\s*(Sr\.?|No\.?)", line.strip()) and len(out) > 0 and not re.search(r"Index", line):
            on = False
    return out


def _index_in_heading(txt: str) -> str | None:
    """The one tracked index a long heading names ("Revision in criteria and replacements in Nifty Energy index")."""
    found = set()
    for m in re.finditer(r"((?:S&P\s+)?(?:CNX|Nifty)(?:\s+[A-Za-z0-9&]+){0,3}?)\s+(?:Index|indices)\b", txt, re.I):
        words = m.group(1).split()
        for i in range(len(words)):
            c = canon_index(" ".join(words[i:]))
            if c:
                found.add(c)
                break
    return next(iter(found)) if len(found) == 1 else None


def _default_section(lines: list[str], title: str) -> str | None:
    """The one tracked index a release without section headings is about, from its intro or title."""
    for line in lines:
        h = _HEADING.match(line)
        if h and len(h.group(1)) < 60 and re.search(r"nifty|cnx|index", h.group(1), re.I) and not re.search(r"\bLtd\b|Limited", h.group(1)):
            return None
    intro = []
    for line in lines:
        if re.search(r"being (?:ex|in)cluded", line) or _HEADING.match(line):
            break
        intro.append(line)
    text = re.sub(r"\s+", " ", " ".join(intro) + " " + title)
    found = set()
    for m in re.finditer(r"((?:S&P\s+)?(?:CNX|Nifty|NIFTY)(?:\s+[A-Za-z0-9&]+){0,3})\s+(?:Index|index|indices)", text):
        c = canon_index(m.group(1))
        if c:
            found.add(c)
    return next(iter(found)) if len(found) == 1 else None


def parse_tables(text: str, title: str, release: str, release_date: date | None) -> list[ReleaseEvent]:
    lines = text.splitlines()
    head = " ".join(lines[:60])
    dates = find_dates(re.sub(r"\s+", " ", head)) or find_dates(title)
    eff = dates[0] if dates else None
    sec: str | None = _default_section(lines, title)
    unknown_sec = False
    mode: str | None = None
    has_symbol_col = False
    ev: list[ReleaseEvent] = []
    pending_footnote: list[int] = []
    for i, line in enumerate(lines):
        if _STOP_LINE.match(line):
            break
        flat = line.strip()
        if not flat:
            continue
        if flat.startswith("*") and ev:
            note = _clean_name(flat)
            for k in pending_footnote:
                ev[k] = replace(ev[k], note=(ev[k].note + " " + note).strip())
            pending_footnote = []
            continue
        if re.search(r"(effective|w\.?\s?e\.?\s?f\.?|with effect)", flat, re.I) and not _FOOTNOTE_DATE.search(flat):
            ctx = " ".join(x.strip() for x in lines[i : i + 2])
            ds = find_dates(ctx)
            if ds:
                eff = ds[0]
        h = _HEADING.match(line)
        if h and not _ROW_SYM.match(line) and (len(h.group(1)) < 60 or (len(h.group(1)) < 120 and not re.search(r"\S\s{3,}\S", h.group(1)) and _index_in_heading(h.group(1)))):
            txt = h.group(1)
            if not re.search(r"\bLtd\b|Limited|Sr\.", txt):
                c = canon_index(txt) or _index_in_heading(txt)
                if c or re.search(r"nifty|cnx|index|indices", txt, re.I):
                    sec, mode, unknown_sec = c, None, c is None
                    if c is None:
                        sec = None
                    continue
        prev_blank = i == 0 or not lines[i - 1].strip()
        bare = canon_index(flat) if len(flat) < 40 and prev_blank else None
        if bare:
            sec, mode, unknown_sec = bare, None, False
            continue
        if prev_blank and len(flat) < 40 and _BARE_INDEX.fullmatch(flat):
            sec, mode, unknown_sec = None, None, True
            continue
        low = flat.lower()
        if "being excluded" in low or re.match(r"^exclusions?\s*:?$", low) or re.search(r"following compan(?:y|ies) (?:shall|will) be excluded", low):
            mode = "out"
            continue
        if "being included" in low or re.match(r"^inclusions?\s*:?$", low) or re.search(r"following compan(?:y|ies) (?:shall|will) be included", low):
            mode = "in"
            continue
        if _is_header_row(flat):
            has_symbol_col = bool(re.search(r"Symbol", flat, re.I))
            continue
        if not (sec and mode) or unknown_sec:
            continue
        r = _ROW_SYM_DATE.match(line)
        if r:
            row_eff = parse_date(re.match(DATE_RE, r.group(4))) or eff
            ev.append(ReleaseEvent(release, release_date, row_eff, sec, mode, r.group(3), _clean_name(r.group(2)), "table"))
            continue
        r = _ROW_SYM.match(line) or (_ROW_SYM_TIGHT.match(line) if has_symbol_col else None)
        if r and (has_symbol_col or re.search(r"[A-Z]{2,}", r.group(3))) and not re.fullmatch(r"LTD|LIMITED", r.group(3)):
            ev.append(ReleaseEvent(release, release_date, eff, sec, mode, r.group(3), _clean_name(r.group(2)), "table", "*" if r.group(4) or "*" in r.group(2) else ""))
            if ev[-1].note:
                pending_footnote.append(len(ev) - 1)
            continue
        r = _ROW_NAME.match(line)
        if r and not has_symbol_col and len(r.group(2)) < 80 and not re.search(r"\d{4}|crore|market cap", r.group(2), re.I):
            nm = r.group(2)
            ev.append(ReleaseEvent(release, release_date, eff, sec, mode, "", _clean_name(nm), "table-name", "*" if "*" in nm else ""))
            if "*" in nm:
                pending_footnote.append(len(ev) - 1)
    return ev


def _names(s: str) -> list[str]:
    parts = re.split(r",\s*(?:and\s+)?|(?<=Ltd\.)\s+and\s+|(?<=Limited)\s+and\s+", s.strip())
    return [_clean_name(x) for x in parts if x.strip()]


def parse_prose(text: str, title: str, release: str, release_date: date | None) -> list[ReleaseEvent]:
    """Demerger releases: dummy symbol inclusions, later exclusions of the listed entities.

    A release with lettered parts (A., B.) is parsed part by part, each with its own index list.
    """
    parts = re.split(r"\n(?=\s*[A-H]\.\s+\S)", text)
    head = find_dates(re.sub(r"\s+", " ", " ".join(text.splitlines()[:40]))) or find_dates(title)
    default = head[0] if head else None
    if len(parts) > 1:
        out = []
        for part in parts:
            out += _parse_prose_part(part, release, release_date, default)
        return out
    return _parse_prose_part(text, release, release_date, default)


def _parse_prose_part(text: str, release: str, release_date: date | None, default: date | None = None) -> list[ReleaseEvent]:
    flat = re.sub(r"\s+", " ", text)
    idx = _index_list(text.splitlines())
    if not idx:
        return []
    ev: list[ReleaseEvent] = []
    for m in re.finditer(rf"inclusion of (.{{0,400}}?)with (?:a )?dummy symbols?\s*{QUOTE}(.{{0,120}}?)[\u201d\"]?\s*(?:respectively|on account|in various)", flat, re.I):
        syms = re.findall(rf"\(\s*({SYM})\s*\)", m.group(1))
        dums = re.findall(r"\b(DUMMY[A-Z0-9&\-]*)", m.group(2))
        if syms and len(syms) == len(dums):
            ev += [ReleaseEvent(release, release_date, None, "*", "alias", d, s_, "prose") for d, s_ in zip(dums, syms, strict=True)]
    sym_exc = re.search(rf"\(Symbol:\s*({SYM})\)\s+shall be excluded", flat)
    if sym_exc:
        ds = find_dates(flat[sym_exc.start():]) or find_dates(flat)
        return [ReleaseEvent(release, release_date, ds[0] if ds else default, i, "out", sym_exc.group(1), "", "prose") for i in idx]
    exc = re.search(r"(?:decided to|shall)\s+exclude\s+(.{0,300}?)\s+from\s", flat)
    if exc:
        syms = re.findall(rf"\(\s*({SYM})\s*\)", exc.group(1))
        hit = re.search(r"\bas\s+(.{0,200}?)\s+(?:has|have)\s+not\s+hit", flat)
        if not syms and re.fullmatch(SYM, exc.group(1).strip()):
            syms = [exc.group(1).strip()]
        if not syms and hit:
            syms = re.findall(rf"\(\s*({SYM})\s*\)", hit.group(1))
        listed = re.search(r"After the demerger,?\s+(.{0,300}?)\s+(?:was|were) listed", flat)
        if not syms and listed:
            syms = re.findall(rf"\(\s*({SYM})\s*\)", listed.group(1))
        ds = find_dates(flat[exc.start():]) or find_dates(flat)
        for sym in dict.fromkeys(syms):
            nm = re.search(rf"([A-Z][^()]{{2,80}}?)\s*\(\s*{re.escape(sym)}\s*\)", exc.group(1) + " " + (hit.group(1) if hit else ""))
            for i in idx:
                ev.append(ReleaseEvent(release, release_date, ds[0] if ds else default, i, "out", sym, _clean_name(nm.group(1)) if nm else "", "prose"))
        ref = re.search(r"had announced inclusion of (.{0,500}?)effective from ", flat)
        ref_d = find_dates(flat[ref.end() - len("effective from "):][:60]) if ref else []
        if ref_d:
            for sym in dict.fromkeys(syms):
                for i in idx:
                    ev.append(ReleaseEvent(release, release_date, ref_d[0], i, "in", sym, "", "prose"))
        dums = re.findall(r"\b(DUMMY[A-Z0-9&\-]*)", flat)
        if len(set(dums)) == 1 and len(set(syms)) == 1 and not any(e.action == "alias" for e in ev):
            ev.append(ReleaseEvent(release, release_date, None, "*", "alias", dums[0], syms[0], "prose"))
        return ev
    inc = re.search(r"demerged entit(?:y|ies),?\s+(?:(.+?)\s*\(?\s*)?with\s+(?:a\s+)?dummy\s+symbols?\s*(.{0,120}?)(?:respectively|shall|will|\))", flat, re.I)
    if inc and re.search(r"(?:shall|will) be included", flat, re.I):
        dums = re.findall(r"\b(DUMMY[A-Z0-9&\-]*)", inc.group(2))
        names = _names(inc.group(1) or "")
        if len(names) != len(dums):
            names = [""] * len(dums)
        ds = find_dates(flat[inc.start():]) or find_dates(flat)
        for d, nm in zip(dums, names, strict=True):
            for i in idx:
                ev.append(ReleaseEvent(release, release_date, ds[0] if ds else default, i, "in", d, nm, "prose"))
    return ev


_REMARK = re.compile(rf"\s({SYM})\s{{2,}}(Inclusion revoked|Exclusion revoked|Inclusion|Exclusion)\s*$")
_REMARK_ACTION = {"Inclusion": "in", "Exclusion": "out", "Inclusion revoked": "revoke-in", "Exclusion revoked": "revoke-out"}


def parse_remarks(text: str, title: str, release: str, release_date: date | None) -> list[ReleaseEvent]:
    """Tables of `Index Name | Security | Symbol | Remarks` rows, used for revocations since 2024.

    The index name sits somewhere inside its block of rows, so each symbol row
    goes to the nearest line that names an index.
    """
    lines = text.splitlines()
    if not any(re.search(r"\bRemarks\b", x) for x in lines):
        return []
    dates = find_dates(re.sub(r"\s+", " ", " ".join(lines[:40]))) or find_dates(title)
    eff = dates[0] if dates else None
    anchors: list[tuple[int, str | None]] = []
    rows: list[tuple[int, str, str]] = []
    for n, line in enumerate(lines):
        if _STOP_LINE.match(line):
            break
        m = re.search(r"(?:^|\s)(Nifty\s?\S*(?:\s\S+){0,3}?)(?=\s{2,}|$)", line[:45], re.I)
        if m and not re.search(r"Index Name", line):
            anchors.append((n, canon_index(m.group(1))))
        r = _REMARK.search(line)
        if r:
            rows.append((n, r.group(1), r.group(2)))
    ev = []
    for n, sym, remark in rows:
        if not anchors:
            break
        _d, idx = min(((abs(a - n), a), c) for a, c in anchors)
        if idx:
            ev.append(ReleaseEvent(release, release_date, eff, idx, _REMARK_ACTION[remark], sym, "", "remarks"))
    return ev


def parse_release(text: str, title: str, release: str, release_date: date | None = None) -> list[ReleaseEvent]:
    ev = parse_tables(text, title, release, release_date) + parse_remarks(text, title, release, release_date)
    seen = {(e.index, e.action, e.symbol, e.effective) for e in ev}
    ev += [e for e in parse_prose(text, title, release, release_date) if (e.index, e.action, e.symbol, e.effective) not in seen]
    return ev
