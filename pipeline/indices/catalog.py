"""Indices tracked, their constituent CSV names and the names releases use for them."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

NSEARCHIVES = "https://nsearchives.nseindia.com/content/indices/{file}"
NIFTYINDICES = "https://www.niftyindices.com/IndexConstituent/{file}"


@dataclass(frozen=True)
class IndexSpec:
    name: str
    file: str
    aliases: tuple[str, ...]
    nominal: tuple[int, int] | None = None
    launched: date | None = None
    derived_from: tuple[str, ...] = ()

    @property
    def urls(self) -> tuple[str, str]:
        return NSEARCHIVES.format(file=self.file), NIFTYINDICES.format(file=self.file)


# launched: first day of membership, from NSE Indices launch releases and factsheets; no rows before it.
INDICES: tuple[IndexSpec, ...] = (
    IndexSpec("NIFTY 50", "ind_nifty50list.csv", ("nifty 50", "s&p cnx nifty", "cnx nifty", "nifty", "nifty50"), (50, 51)),
    IndexSpec("NIFTY NEXT 50", "ind_niftynext50list.csv", ("nifty next 50", "cnx nifty junior", "nifty junior", "s&p cnx nifty junior", "niftynext50"), (50, 51)),
    IndexSpec("NIFTY 100", "ind_nifty100list.csv", ("nifty 100", "cnx 100", "s&p cnx 100", "nifty100"), (100, 102), derived_from=("NIFTY 50", "NIFTY NEXT 50")),
    IndexSpec("NIFTY 200", "ind_nifty200list.csv", ("nifty 200", "cnx 200", "nifty200"), (200, 202), date(2011, 7, 19)),
    IndexSpec("NIFTY 500", "ind_nifty500list.csv", ("nifty 500", "s&p cnx 500", "cnx 500", "nifty500"), (500, 504)),
    IndexSpec("NIFTY BANK", "ind_niftybanklist.csv", ("nifty bank", "bank nifty", "cnx bank", "niftybank"), (10, 14)),
    IndexSpec("NIFTY MIDCAP 150", "ind_niftymidcap150list.csv", ("nifty midcap 150", "niftymidcap150"), (150, 152), date(2016, 4, 1)),
    IndexSpec("NIFTY SMALLCAP 250", "ind_niftysmallcap250list.csv", ("nifty smallcap 250", "niftysmallcap250"), (250, 252), date(2016, 4, 1)),
    IndexSpec("NIFTY IT", "ind_niftyitlist.csv", ("nifty it", "cnx it", "niftyit")),
    IndexSpec("NIFTY AUTO", "ind_niftyautolist.csv", ("nifty auto", "cnx auto", "niftyauto"), launched=date(2011, 7, 12)),
    IndexSpec("NIFTY FMCG", "ind_niftyfmcglist.csv", ("nifty fmcg", "cnx fmcg", "niftyfmcg")),
    IndexSpec("NIFTY PHARMA", "ind_niftypharmalist.csv", ("nifty pharma", "cnx pharma", "niftypharma")),
    IndexSpec("NIFTY METAL", "ind_niftymetallist.csv", ("nifty metal", "cnx metal", "niftymetal"), launched=date(2011, 7, 12)),
    IndexSpec("NIFTY ENERGY", "ind_niftyenergylist.csv", ("nifty energy", "cnx energy", "niftyenergy")),
    IndexSpec("NIFTY REALTY", "ind_niftyrealtylist.csv", ("nifty realty", "cnx realty", "niftyrealty")),
    IndexSpec("NIFTY MEDIA", "ind_niftymedialist.csv", ("nifty media", "cnx media", "niftymedia"), launched=date(2011, 7, 19)),
    IndexSpec("NIFTY PSU BANK", "ind_niftypsubanklist.csv", ("nifty psu bank", "cnx psu bank", "niftypsubank")),
    IndexSpec("NIFTY FINANCIAL SERVICES", "ind_niftyfinancelist.csv", ("nifty financial services", "nifty fin service", "cnx finance", "niftyfinance"), launched=date(2011, 9, 7)),
    IndexSpec("NIFTY PRIVATE BANK", "ind_nifty_privatebanklist.csv", ("nifty private bank", "niftypvtbank"), launched=date(2016, 1, 5)),
)

BY_NAME = {s.name: s for s in INDICES}
_ALIAS = {a: s.name for s in INDICES for a in s.aliases}


def canon_index(text: str) -> str | None:
    """Map a heading such as 'S&P CNX Nifty Index' to a catalog name, or None."""
    s = re.sub(r"\(.*?\)|\*+|[’']s\b", "", text).lower()
    s = re.sub(r"\b(index|indices)\b", "", s)
    s = re.sub(r"\s+", " ", s).strip(" :.,-\u2013")
    return _ALIAS.get(s)
