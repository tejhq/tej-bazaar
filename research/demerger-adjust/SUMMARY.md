# Demerger adjustment: method, validation, old vs new

Date: 2026-12-20. Branch `fix/demerger-adjust`. Inputs: R2 `tej-bazaar` `nse/`, `actions/nse_*` (the published, already reparsed and derived actions). Scripts in `scripts/` (`pull.py` fetches, `explore.py` first look, `compare.py` builds every CSV here). `cache/` is gitignored.

## Rule

factor = `ex_open / (prev_close * other_factor)`, V = `prev_close * other_factor - ex_open`.

- `prev_close`: close on the last session before the ex date (same lookup as dividends).
- `ex_open`: open of the first session on or after the ex date.
- `other_factor`: product of other actions on the same instrument and ex date (AGI and AJMERA had a dividend, AHLEAST a 1:2 bonus on the demerger day).

Skipped (factor 1.0, logged with a reason) when:

| reason | rule |
|---|---|
| `no_price`, `no_open_column` | a price is missing |
| `stale_prev_session` | previous session more than 10 days before the ex date |
| `no_ex_session` | no session within 5 days after the ex date (MEGH: the parent stopped trading) |
| `no_drop` | open at or above the previous close |
| `within_noise` | drop smaller than 1% or than 2.5 x the stock's own std of log(open / previous close) over the last 120 sessions |
| `implausible_factor` | factor below 0.02 |
| `open_close_disagree` | abs(log(close / open)) above 0.25 on the ex date |

Applied factors under 0.3 carry `reason = deep` so they can be reviewed. No per-stock override list.

## Why the ex-date open

(a) Ex-date open. Since 2023 NSE runs a special pre-open call auction on a demerger ex date and the discovered price is the day's open in the bhavcopy. Checked against press coverage:

| case | our ex open | our V | reported |
|---|---:|---:|---|
| RELIANCE 2023-07-20 | 2580.00 | 261.85 | JFSL deemed 261.85 |
| ITC 2025-01-06 | 455.60 | 26.00 | ITC discovered 455.60, ITC Hotels implied about 26 per ITC share (Business Standard, Angel One) |
| SIEMENS 2025-04-07 | 2450.00 | 2478.15 | Siemens ex-energy opened 2450, implied Siemens Energy India 2478 (Jefferies, Nuvama 2478.20) |
| TMPV 2025-10-14 | 400.00 | 260.75 | TMPV discovered 400, TMCV reference 260.75 (Business Standard) |
| PEL 2022-08-30 | 1055.05 | 871.45 | opened 1050 ex-demerger on BSE (Business Standard), before the special session existed |
| NMDC 2022-10-27 | 92.25 | 38.50 | "started trading at 94" (IIFL), before the special session existed |

Before the special session the open is the normal pre-open equilibrium, which already prices the parent ex the spin-off (PEL, NMDC, TATACHEM above). The error is the overnight market move plus any news, which is why the noise rule exists.

(b) New entity listing price x entitlement ratio. Rejected as a rule:
- No NSE demerger `raw_subject` carries a ratio (all read "Demerger" or "Scheme Of ... Demerger"), so it would need a hand table.
- Where it can be checked by hand it is far off, because the listing comes weeks later: ITC Hotels 1:10 at a 180 listing open gives 18.0 vs 26.0 (-31%); Siemens Energy India 1:1 at 2840 vs 2478 (+15%); TMCV 1:1 at 335 vs 260.75 (+28%); Piramal Pharma 4:1 at 200 gives 800 vs 871 (-8%); Kwality Wall's 1:1 at 29.8 vs 40.2 (-26%). Only JFSL (262.0 vs 261.85) agreed.

(c) Fallback: none. When (a) fails its checks the event is left unscaled and logged, not estimated another way.

## Counts (NSE, 108 demerger rows, 2010 to 2026)

- adjusted: 96 (80 clean, 16 flagged `deep`)
- skipped: 12 (9 `within_noise`, 2 `no_drop`, 1 `no_ex_session`)
- Ex-date move in `adj_close` for the 96 adjusted events: median abs 4.9%, 90th percentile 6.2%, range -12.7% to +18.3%. Before: median -26.5%. Events with an adj move below -20%: 57 before, 0 after. Many land at exactly +/-5%: the stock hit its circuit band after the call auction, which is a real move.

## Validation table (15 largest raw drops plus named cases)

| symbol | ex_date | raw move | status | reason | prev close | ex open | V | factor | old adj move | new adj move |
|---|---|---:|---|---|---:|---:|---:|---:|---:|---:|
| KESORAMIND | 2025-03-10 | -95.3% | adjusted | deep | 204.72 | 10.23 | 194.49 | 0.0500 | -95.3% | -5.1% |
| SUVEN | 2020-01-21 | -94.7% | adjusted | deep | 301.45 | 15.20 | 286.25 | 0.0504 | -94.7% | 4.9% |
| BHAGYANGR | 2026-10-08 | -90.9% | adjusted | deep | 454.55 | 39.00 | 415.55 | 0.0858 | -90.9% | 6.2% |
| GFLLIMITED | 2019-08-06 | -89.1% | adjusted | deep | 880.85 | 101.00 | 779.85 | 0.1147 | -89.1% | -5.0% |
| MIRZAINT | 2023-03-29 | -86.3% | adjusted | deep | 252.85 | 33.00 | 219.85 | 0.1305 | -86.3% | 5.0% |
| VERANDA | 2026-10-06 | -86.0% | adjusted | deep | 212.76 | 28.40 | 184.36 | 0.1335 | -86.0% | 4.7% |
| NDLVENTURE | 2022-11-22 | -84.2% | adjusted | deep | 436.75 | 65.65 | 371.10 | 0.1503 | -84.2% | 5.0% |
| INDIAGLYCO | 2026-09-02 | -78.8% | adjusted | deep | 1111.70 | 225.00 | 886.70 | 0.2024 | -78.8% | 5.0% |
| NIITLTD | 2023-06-08 | -76.1% | adjusted | deep | 405.40 | 92.15 | 313.25 | 0.2273 | -76.1% | 5.0% |
| SHANKARA | 2025-09-24 | -75.5% | adjusted | deep | 990.50 | 255.00 | 735.50 | 0.2574 | -75.5% | -5.0% |
| OCCL | 2024-07-01 | -74.1% | adjusted | deep | 809.80 | 199.00 | 610.80 | 0.2457 | -74.1% | 5.3% |
| AGI | 2019-08-19 | -73.7% | adjusted | deep | 234.85 | 65.00 | 166.85 | 0.2804 | -73.4% | -5.0% |
| BORORENEW | 2020-03-06 | -73.6% | adjusted | deep | 188.80 | 47.50 | 141.30 | 0.2516 | -73.6% | 5.0% |
| ROSSELLIND | 2024-09-20 | -72.5% | adjusted | deep | 621.65 | 179.80 | 441.85 | 0.2892 | -72.5% | -5.0% |
| HERCULES | 2024-10-11 | -70.6% | adjusted | deep | 678.90 | 190.00 | 488.90 | 0.2799 | -70.6% | 5.0% |
| IDFC | 2015-09-29 | -1.1% | skipped | within_noise | 140.50 | 139.20 |  | 1.0000 | -1.1% | -1.1% |
| IDFC | 2015-10-01 | -57.2% | adjusted |  | 141.05 | 69.15 | 71.90 | 0.4903 | -57.2% | -12.7% |
| TATACHEM | 2020-03-04 | -56.5% | adjusted |  | 724.45 | 315.00 | 409.45 | 0.4348 | -56.5% | -0.0% |
| PEL | 2022-08-30 | -44.8% | adjusted |  | 1926.50 | 1055.05 | 871.45 | 0.5477 | -44.8% | 0.8% |
| NMDC | 2022-10-27 | -20.2% | adjusted |  | 130.75 | 92.25 | 38.50 | 0.7055 | -20.2% | 13.1% |
| RELIANCE | 2023-07-20 | -7.8% | adjusted |  | 2841.85 | 2580.00 | 261.85 | 0.9079 | -7.8% | 1.5% |
| RAYMOND | 2024-07-11 | -36.6% | adjusted |  | 3156.10 | 1906.00 | 1250.10 | 0.6039 | -36.6% | 5.0% |
| ITC | 2025-01-06 | -8.1% | adjusted |  | 481.60 | 455.60 | 26.00 | 0.9460 | -8.1% | -2.8% |
| SIEMENS | 2025-04-07 | -42.9% | adjusted |  | 4928.15 | 2450.00 | 2478.15 | 0.4971 | -42.9% | 14.8% |
| RAYMOND | 2025-05-14 | -64.8% | adjusted |  | 1564.30 | 525.00 | 1039.30 | 0.3356 | -64.8% | 5.0% |
| ABFRL | 2025-05-22 | -66.6% | adjusted |  | 268.95 | 98.00 | 170.95 | 0.3644 | -66.6% | -8.3% |
| TMPV | 2025-10-14 | -40.2% | adjusted |  | 660.75 | 400.00 | 260.75 | 0.6054 | -40.2% | -1.1% |
| HINDUNILVR | 2025-12-05 | -5.0% | adjusted |  | 2462.20 | 2422.00 | 40.20 | 0.9837 | -5.0% | -3.4% |
| VEDL | 2026-04-30 | -64.9% | adjusted |  | 773.60 | 289.50 | 484.10 | 0.3742 | -64.9% | -6.2% |

Vedanta 2026-04-30 is a multi-entity split (V 484.10, factor 0.374); no press figure checked. L&T has no demerger row in the feed since 2010. Bajaj Finserv 2008 is out of range.

## Skipped events

| symbol | ex_date | reason | raw move |
|---|---|---|---:|
| JUBLPHARMA | 2010-11-25 | within_noise | -5.5% |
| JINDALPOLY | 2013-07-17 | within_noise | -3.1% |
| SFCL | 2015-04-23 | within_noise | -1.4% |
| IDFC | 2015-09-29 | within_noise | -1.1% |
| GREENPLY | 2019-07-12 | within_noise | -5.8% |
| SHARDAMOTR | 2020-03-26 | within_noise | -5.7% |
| CCAVENUE | 2020-12-10 | within_noise | -2.9% |
| MEGH | 2021-05-18 | no_ex_session |  |
| UEL | 2024-05-22 | no_drop | 267.5% |
| DALMIASUG | 2025-10-31 | no_drop | -0.7% |
| GENUSPOWER | 2026-02-06 | within_noise | 3.4% |
| INOXGREEN | 2026-07-31 | within_noise | -3.1% |

UEL's first session after the ex date opened at 3.5x the previous close (a re-listing or consolidation, not a demerger price), so it is correctly not scaled. GREENPLY 2019 and SHARDAMOTR 2020 fell about 5.7% by the close but opened within noise; left unscaled. HINDUNILVR 2025-12-05 (V 40.2, 1.6%) and JHS 2023-09-11 pass at 2.5 sigma and are applied.

## Old vs new adjusted prices (all NSE years, same inputs, same CLI)

`tej-bazaar actions adjust --all-years --exchange nse` with master (`run_old`) and this branch (`run_new`, plus `--demerger-dir`).

- Rows: 7,432,003 in both; 246,969 (3.3%) have a different `adj_close`. Per year in `per_year_changes.csv`.
- Instruments changed: 99 raw ISINs, all in the 91 instrument chains with an applied demerger (the extra 8 are legacy ISINs in those chains). Assertion in `compare.py`: every changed ISIN maps to a chain with an applied demerger.
- Every other row has an exactly equal `adj_close` and `adj_factor_cumulative`, and every non-adjusted column is identical in all rows.
- Largest change in a cumulative factor: 21.56x (KESORAMIND before 2019-12-24, two demergers 0.928 x 0.05).

Files: `demerger_events.csv` (every event, rule inputs, V, factor, raw / old / new ex-date move), `per_year_changes.csv`, `summary_counts.csv`.

## Not handled

- Rights issues, buybacks and mergers are still not scaled.
- 81 NSE `type = other` rows mention a demerger or scheme of arrangement (data scout count); they are not scaled. A demerger the feed never types as one stays unscaled.
- BSE: the same rule runs on BSE demerger rows, not validated here.
