"""Resolve release symbols and company names to ISINs as of a date.

Releases carry no ISIN. A symbol maps through the NSE symbol history
(symbol, isin, valid_from, valid_to); a name maps through every
(name, ISIN) pair seen in constituent lists, the NSE equity master, bhavcopy
names and symbol-bearing releases. The join key is the first 9 ISIN
characters, which survives face-value splits.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date, timedelta
from difflib import SequenceMatcher

import polars as pl

from pipeline.indices.snapshot import isin_key

_STOP = {"the", "ltd", "limited", "co", "company", "corp", "corporation", "corpn", "of", "and", "pvt", "private", "inc", "plc"}
_SUBS = (
    (r"\binds?\b", "industries"),
    (r"\bintl\b", "international"),
    (r"\bfin\b", "finance"),
    (r"\bsvcs?\b", "services"),
    (r"\bdev\b", "development"),
    (r"\btech\b", "technologies"),
    (r"\b\(i\)|\(india\)", " india "),
    (r"\bhsg\b", "housing"),
    (r"\bengg\b", "engineering"),
    (r"\bpharma\b", "pharmaceuticals"),
)
NEAR_DAYS = 120


def norm_name(name: str) -> str:
    s = name.lower().replace("&", " and ")
    for a, b in _SUBS:
        s = re.sub(a, b, s)
    s = re.sub(r"[^a-z0-9 ]", " ", s)
    toks = [t for t in s.split() if t not in _STOP]
    return " ".join(toks)


@dataclass
class Resolver:
    symbol_iv: dict[str, list[tuple[date, date, str]]] = field(default_factory=lambda: defaultdict(list))
    key_iv: dict[str, list[tuple[date, date, str, str]]] = field(default_factory=lambda: defaultdict(list))
    names: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    key_names: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))
    pairs: dict[str, list[tuple[date, str]]] = field(default_factory=lambda: defaultdict(list))
    fixed_symbols: dict[str, list[tuple[date, date, str]]] = field(default_factory=lambda: defaultdict(list))
    fixed_names: dict[str, str] = field(default_factory=dict)
    fixed_key_symbol: dict[str, list[tuple[date, date, str, str]]] = field(default_factory=lambda: defaultdict(list))
    isin_of_key: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_symbol_history(cls, history: pl.DataFrame) -> Resolver:
        r = cls()
        for row in history.sort("valid_from").iter_rows(named=True):
            k = isin_key(row["isin"])
            if not k:
                continue
            r.symbol_iv[row["symbol"]].append((row["valid_from"], row["valid_to"], row["isin"]))
            r.key_iv[k].append((row["valid_from"], row["valid_to"], row["isin"], row["symbol"]))
            r.isin_of_key.setdefault(k, row["isin"])
        return r

    def add_pair(self, symbol: str, isin: str, seen: date, name: str = "") -> None:
        k = isin_key(isin)
        if not k:
            return
        self.pairs[symbol.upper()].append((seen, isin))
        self.isin_of_key.setdefault(k, isin)
        if name:
            self.add_name(name, k)

    def add_name(self, name: str, key: str) -> None:
        n = norm_name(name)
        if n:
            self.names[n].add(key)
            self.key_names[key].add(n)

    def fix_symbol(self, symbol: str, isin: str, start: date, end: date) -> None:
        self.fixed_symbols[symbol.upper()].append((start, end, isin))
        self.fixed_key_symbol[isin[:9]].append((start, end, isin, symbol.upper()))
        self.isin_of_key.setdefault(isin[:9], isin)

    def symbol(self, sym: str, on: date) -> str | None:
        """Full ISIN traded under `sym` around `on`, or None."""
        sym = sym.upper()
        for a, b, i in self.fixed_symbols.get(sym, ()):
            if a <= on <= b:
                return i
        iv = self.symbol_iv.get(sym, [])
        for a, b, i in iv:
            if a <= on <= b:
                return i
        best = None
        for a, b, i in iv:
            gap = (a - on).days if on < a else (on - b).days
            if gap <= NEAR_DAYS and (best is None or gap < best[0]):
                best = (gap, i)
        if best:
            return best[1]
        ps = self.pairs.get(sym, [])
        if ps:
            return min(ps, key=lambda p: abs((p[0] - on).days))[1]
        return None

    def symbol_on(self, key: str, on: date) -> tuple[str | None, str | None]:
        """(isin, symbol) a key traded under on `on`, nearest interval if none covers it."""
        for a, b, i, s in self.fixed_key_symbol.get(key, ()):
            if a <= on <= b:
                return i, s
        iv = self.key_iv.get(key, []) or self.fixed_key_symbol.get(key, [])
        if not iv:
            return self.isin_of_key.get(key), None
        for a, b, i, s in iv:
            if a <= on <= b:
                return i, s
        a, b, i, s = min(iv, key=lambda x: min(abs((x[0] - on).days), abs((x[1] - on).days)))
        return i, s

    def traded(self, key: str, on: date, slack: int = 30) -> bool:
        for a, b, _i, _s in self.key_iv.get(key, ()):
            if a - timedelta(days=slack) <= on <= b + timedelta(days=slack):
                return True
        return False

    def name(self, name: str, on: date, candidates: set[str] | None = None) -> str | None:
        """ISIN key for a company name, optionally restricted to `candidates`."""
        n = norm_name(name)
        if not n:
            return None
        if n in self.fixed_names:
            return self.fixed_names[n]
        exact = self.names.get(n, set())
        if candidates is not None:
            hit = exact & candidates
            if len(hit) == 1:
                return next(iter(hit))
            return self._fuzzy(n, candidates, on) or self._symbol_guess(n, on, candidates)
        live = {k for k in exact if self.traded(k, on)} or exact
        if len(live) == 1:
            return next(iter(live))
        pool = {k for k in self.key_names if self.traded(k, on)}
        return self._fuzzy(n, pool, on) or self._symbol_guess(n, on)

    def _fuzzy(self, n: str, pool: set[str], on: date) -> str | None:
        scored = []
        for k in pool:
            best = 0.0
            for cand in self.key_names.get(k, ()):
                if cand == n:
                    s = 1.0
                elif cand.startswith(n + " ") or n.startswith(cand + " "):
                    s = 0.93
                else:
                    s = SequenceMatcher(None, n, cand).ratio()
                best = max(best, s)
            if best:
                scored.append((best, k))
        scored.sort(reverse=True)
        if not scored or scored[0][0] < 0.86:
            return None
        if len(scored) > 1 and scored[0][0] - scored[1][0] < 0.04:
            return None
        return scored[0][1]

    def _symbol_guess(self, n: str, on: date, pool: set[str] | None = None) -> str | None:
        """Symbol traded around `on` that the squashed name starts with (Sesa Goa Ltd to SESAGOA)."""
        squashed = n.replace(" ", "").upper()
        best = None
        for sym, iv in self.symbol_iv.items():
            if len(sym) < 4 or not (squashed.startswith(sym) or sym.startswith(squashed[:10])):
                continue
            for a, b, i in iv:
                if pool is not None and isin_key(i) not in pool:
                    continue
                if a - timedelta(days=30) <= on <= b + timedelta(days=30) and (best is None or len(sym) > len(best[0])):
                    best = (sym, i)
        return isin_key(best[1]) if best else None


def load_history(path) -> pl.DataFrame:
    df = pl.read_parquet(path)
    if "exchange" in df.columns:
        df = df.filter(pl.col("exchange") == "NSE")
    return df.select("isin", "symbol", "valid_from", "valid_to")

