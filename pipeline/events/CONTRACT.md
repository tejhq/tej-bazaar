# Events data contract (pipeline to API)

NSE only. Private bucket only (the one named by `FO_BUCKET` in tej-bazaar, `R2_FO_BUCKET` default `tej-fo` in tej-api). Never HF, never the public bucket.

## Paths

One parquet per year per dataset, rewritten on refresh, sorted by `(symbol, <date col>)`:

```
events/deals/year=YYYY/deals_YYYY.parquet          year of `date`
events/insider/year=YYYY/insider_YYYY.parquet      year of `broadcast_at`
events/sast/year=YYYY/sast_YYYY.parquet            year of `broadcast_at`
events/pledges/year=YYYY/pledges_YYYY.parquet      year of `broadcast_at`
```

Timestamps are `TIMESTAMP` (no zone) in IST, as NSE broadcasts them. Dates are `DATE`. Missing values are NULL, never empty strings or 0 placeholders. `symbol` is the NSE symbol as of the record; `isin` is NULL when not resolvable. Text is trimmed, internal whitespace collapsed, original case kept.

## deals

| col | type | notes |
|---|---|---|
| date | DATE | trade date |
| symbol | VARCHAR | |
| isin | VARCHAR | via symbol_history at `date` |
| deal_type | VARCHAR | `bulk` or `block` |
| client | VARCHAR | as published |
| client_norm | VARCHAR | upper, punctuation stripped, LTD/LIMITED/PVT/PRIVATE unified |
| side | VARCHAR | `BUY` or `SELL` |
| qty | BIGINT | |
| price | DOUBLE | trade or weighted average price |
| value | DOUBLE | qty * price |
| remarks | VARCHAR | |
| is_prop | BOOLEAN | client on the known HFT/prop list (pipeline keeps the list in code) |

Unique key: (date, symbol, deal_type, client, side, qty, price).

## insider (SEBI PIT Reg 7)

| col | type | notes |
|---|---|---|
| broadcast_at | TIMESTAMP | exchange dissemination time |
| symbol | VARCHAR | |
| isin | VARCHAR | from XBRL when present, else symbol_history |
| person | VARCHAR | |
| category | VARCHAR | Promoters, Promoter Group, Director, KMP, Designated Employees, Immediate relative, Other (as published) |
| security_type | VARCHAR | |
| txn_type | VARCHAR | raw: Buy, Sell, Pledge, Revoke, Invoke, ... |
| side | VARCHAR | `BUY`, `SELL` or NULL for non-trades |
| mode | VARCHAR | Market Purchase, Market Sale, ESOP, Off Market, Inter-se, Gift, ... |
| qty | BIGINT | |
| value | DOUBLE | INR |
| price | DOUBLE | value / qty, NULL if either missing or 0 |
| pre_qty | BIGINT | |
| pre_pct | DOUBLE | |
| post_qty | BIGINT | |
| post_pct | DOUBLE | |
| trade_from | DATE | |
| trade_to | DATE | |
| intimated_on | DATE | |
| exchange | VARCHAR | where executed |
| filing_id | VARCHAR | legacy `pid` or new `appId` |
| record_id | VARCHAR | stable per row: legacy `did`, else filing_id + row index |
| submission | VARCHAR | `Original` or `Revision` (legacy: `Original`) |
| source | VARCHAR | `pit` (to 2026-04-30) or `pit_xbrl` (from 2026-05-03) |

## sast (Reg 29 and depository SDD)

| col | type | notes |
|---|---|---|
| broadcast_at | TIMESTAMP | |
| symbol | VARCHAR | |
| isin | VARCHAR | |
| acquirer | VARCHAR | |
| is_promoter | BOOLEAN | |
| regulation | VARCHAR | e.g. `29(1)`, `29(2)` |
| mode | VARCHAR | |
| side | VARCHAR | `BUY`, `SELL` or NULL |
| qty | BIGINT | shares acquired or sold |
| pct | DOUBLE | % acquired or sold |
| post_qty | BIGINT | |
| post_pct | DOUBLE | |
| trade_from | DATE | |
| trade_to | DATE | |
| filing_id | VARCHAR | |
| source | VARCHAR | `reg29` or `sdd` |

## pledges (Reg 31)

| col | type | notes |
|---|---|---|
| broadcast_at | TIMESTAMP | |
| symbol | VARCHAR | |
| isin | VARCHAR | |
| promoter | VARCHAR | |
| lender | VARCHAR | |
| event | VARCHAR | `Creation`, `Release`, `Invocation` or as published |
| encumbrance_type | VARCHAR | |
| qty | BIGINT | shares in this event |
| pre_pct | DOUBLE | promoter encumbered % before |
| post_pct | DOUBLE | after |
| event_date | DATE | |
| filing_id | VARCHAR | `seqId` |

## Freshness

Daily cron after close: deals for today, insider/sast/pledges for a trailing 7-day window re-pulled and upserted by key. Latest broadcast can lag the trade by days; that is normal.

## Pipeline notes

- Upsert keys: deals as above; insider `record_id`; sast (`source`, `filing_id`, `symbol`, `acquirer`, `mode`, `trade_from`, `trade_to`, `qty`, `post_qty`), since SDD rows share a batch id; pledges `filing_id` (`seqId`).
- SDD `filing_id` is NSE's `mstrSeqNum`, a broadcast batch id shared by many rows.
- Placeholders (`-`, `NA`, `Not Disc.`, `Nil`, ...) are NULL in every text column. Names (client, person, acquirer, promoter, lender) drop trailing filler punctuation.
- Insider XBRL (`in-bse-co`) states holdings as fractions; `pre_pct`/`post_pct` are scaled to percent like the legacy rows. iXBRL is the fallback when the XML is missing.
- Insider `side` is set only for txn_type Buy/Sell. SAST reg29 `side` is NULL for `Both`/`Others` filings. Pledges `pre_pct` is NSE `encumbPerc`, `post_pct` is `postEventHoldingPerc`.
- Insider, SAST and pledges cover `index=equities` only (no SME, InvIT, REIT listings).
