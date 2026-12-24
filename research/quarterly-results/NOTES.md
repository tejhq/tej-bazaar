# Quarterly results: pipeline notes (both eras)

Branch `feat/quarterly-results`. Builds on `research/fundamentals-feasibility/REPORT.md` and the
2026-12-03 spike parser (both untracked in the main checkout). Code: `pipeline/results/`.

## Sources (probed 2026-12-23, plain `requests`, no TLS impersonation)

Listing, JSON object `{"data": [...], "totalCount": N, "page": p, "size": s}`:

- Range mode (daily delta and backfill):
  `https://www.nseindia.com/api/integrated-filing-results?index=equities&type=Integrated%20Filing-%20Financials&from_date=DD-MM-YYYY&to_date=DD-MM-YYYY&page=P&size=S`
  - `page` is 1-based (echoed back 0-based), `size` up to at least 5000. We use one call per
    calendar month with `size=2000`, walking pages until `totalCount` rows are in hand.
  - Filters on the filing's creation date. A revision is its own record (`type_Sub=Revision`,
    new `seq_Id`, own XBRL), created on its own day, so it shows up in the window it was filed in.
  - Revisions come with `broadcast_Date = null`; `creation_Date` and `revised_Date` are set.
- Per symbol: `...&symbol=SYM&period_ended=all&page=P&size=200`. Used for the rotating gap-fill shard.
- Record fields: `seq_Id, symbol, cmName, qe_Date, consolidated, audited, type_Sub, broadcast_Date,
  creation_Date, revised_Date, revision_Remark, xbrl, ixbrl, xbrlFileSize, diff, pdf_attach`.
- Homepage answers 403 (Akamai) but the API answered 200 every time today.

XBRL: `https://nsearchives.nseindia.in/corporate/xbrl/<file>.xml`, no cookie needed. File name
families: `INTEGRATED_FILING_INDAS_`, `_BANKING_`, `_NBFC_INDAS_`, `_NONINDAS_` (SME and other
non Ind AS, usually half-yearly), insurers `INTEGRATED_FILING_LI_` and `IF_INS_COM_IND_AS_` (skipped).

Era: the range listing is empty before April 2025. First period end is 2025-03-31 (Q4 FY25).

## Storage

- `data/fundamentals/raw/results/nse/range/YYYYMMDD_YYYYMMDD.json` and `symbol/<SYM>.json`: listing rows.
- `data/fundamentals/raw/results/nse/xbrl/<YYYY-MM>/<file>.xml.zst`: raw XBRL, zstd via pyarrow
  (no new dependency). Private. Never under `out/`, so `publish-r2` cannot pick it up.
- `data/fundamentals/raw/results/nse/requests.log`: every request with status and size.
- `data/fundamentals/out/fundamentals/results/nse.parquet`: facts (bucket key `fundamentals/results/nse.parquet`).
- `data/fundamentals/out/fundamentals/results/nse_filings.parquet`: one row per listing record with status.

## Schema decisions

- One facts row per filing and period. Every period in a filing whose end equals the reporting
  period end becomes a row: the reporting period (`is_reporting_period`, a quarter for most, a half
  year for half-yearly filers) and the year to date (`period_months` 6, 9 or 12). Quarters only:
  `period_months == 3`. Q4 quarter is read directly (Q4 filings carry Jan to Mar plus FY).
- Integrated filings carry no prior-period comparatives, so a row is only ever "as first filed for
  that period" by that filing. Restated comparatives in PDFs are not in XBRL.
- Every version kept: original and each revision are separate filings and separate rows.
  `store.as_of(df, date)` returns per (isin, period_end, period_months, nature) the latest version
  broadcast on or before that day (IST, whole day), ties to the higher filing id. `store.latest`.
- `broadcast_at` = listing `broadcast_Date`, else `creation_Date` (revisions), with
  `broadcast_src` in the filings file saying which. Naive datetime, IST, like shareholding.
- Values as filed. Money in full rupees whatever `LevelOfRounding` says; `decimals` is precision
  only (checked on TCS, HDFCBANK, BAJFINANCE, RELIANCE, SME filers in lakhs and millions). EPS and
  face value in rupees per share. Ratios (NPA %, CET1, ROA) as plain fractions (0.0111 = 1.11%).
- Unit is checked per fact against the field kind (INR, INR per share, pure); a mismatch drops
  the fact and flags `unit_mismatch:<field>`. Non INR currency flags `non_inr:...`.
- `pat_attributable_to_owners` only on consolidated rows (bank standalone files repeat PAT there).
- Banks have no `revenue_from_operations`: use `interest_earned` (+ `other_income` = `total_income`).
  `total_expenses` for banks is expenditure excluding provisions. `provisions` is bank only;
  NBFC impairment is `impairment_on_financial_instruments`.
- `flags` (comma list) from sanity checks: `scale_suspect` (EPS vs PAT/shares off by 10^2..10^7, and more below),
  `eps_mismatch` (ratio outside 0.5 to 2), `eps_sign`, `owners_pat_zero`, `face_value_odd`,
  `ratio_as_percent:<field>`, `conflict:<field>`. Nothing is corrected silently.
- Concept to field mapping: one table, `pipeline/results/parse.py::CONCEPTS`.

## Daily job

`.github/workflows/daily.yml` job `results`: pull both files from the private bucket (refuse to run
if either is missing), `results fetch --days 100 --refresh`, `results fetch --universe --shard K/30`,
`results download --sleep 1.2 --max-files 3000 --tolerate 25` (only filings not already `ok` in the
filings file), `results build`, `publish-r2`. Exit 2 from NSE is a warning. The runner has no raw
archive, so already-built filings are never re-downloaded; parser upgrades need a local `--reparse`
from the archive and a manual upload.

Bootstrap before enabling: upload the local backfill outputs to `fundamentals/results/` in the
private bucket once (manual, not done here).

`--max-blocked` now defaults to 1 for `fetch` and `download`: the first 403 or 429 stops the run with
exit 2 and is not retried. 5xx and network errors still retry.

## Legacy era (period ends 2018-03-31 to 2024-12-31)

Code: `pipeline/results/legacy.py` (listing), `_legacy_spans` in `parse.py`. Raw files live in
`data/fundamentals/raw/results/nse_legacy/{range,symbol,xbrl}` with `requests.log` and `run.log`.

### Endpoint

`https://www.nseindia.com/api/corporates-financial-results?index=equities&from_date=DD-MM-YYYY&to_date=DD-MM-YYYY&period=Quarterly|Annual`,
or `&symbol=SYM&period=...`. Answers a plain JSON list without cookies or a homepage visit, for the
client name `tej-bazaar/1.0`. A whole month comes in one call, with no paging. It redirects (301) to
`www.nseindia.in`. `period` is required. `Half-Yearly` and `Others` are empty for equities.

### Quirks

- A Q4 XBRL holds both January to March and the full year, so Q4 is a real quarter. It is
  listed twice, as Quarterly and as Annual, with one file. Records are merged per XBRL file, and
  `filing_id` is the XBRL file name without `.xml` (`L<seqNumber>` when there is no XBRL, because
  `seqNumber` is not unique). About 757 files are Annual only: often a consolidated year whose quarter is
  all zeros. The empty quarter is dropped with `blank_period_dropped`.
- Context definitions are missing (2018 to 2019) or wrong (later years). Periods come from the
  file's own start and end facts, checked against the listing. Bank files have no start fact, so
  the listing and the financial year start are used. OneD is the quarter, FourD the year to date.
- Bank ratios have no unit or the wrong one and are accepted. They are already fractions.
- Some 2018 to 2019 files are also listed for earlier comparative periods. Only periods ending at
  the reporting end are emitted, as in the 2025 era.
- The listing shows today's symbol and ISIN for old filings, and has no revision marker.
  `is_revision` is derived: an earlier filing exists for the same symbol, nature and period.
  `type_sub` is null.
- `broadcast_at` in 2018 and part of 2019 is often weeks after the file was made (median 15 days in
  2018; 20% over 7 days in 2019; 8% over 7 days in 2020; about 0 from 2021). RELIANCE Q1 FY19 was
  announced on 27 July 2018 and is listed as broadcast on 7 August. It causes no look-ahead but is unfit for event
  studies: rows more than 2 days late carry `late_broadcast`.

### Coverage (listing fetched 2026-12-23)

80,619 XBRL files, 2,381 symbols; 5,507 filings without XBRL.

| Filed in | files | raw MB | zstd MB |
|---|---|---|---|
| 2018 | 5,774 | 201 | 20 |
| 2019 | 8,812 | 297 | 31 |
| 2020 | 11,272 | 410 | 44 |
| 2021 | 11,622 | 401 | 46 |
| 2022 | 11,714 | 643 | 69 |
| 2023 | 13,191 | 705 | 78 |
| 2024 | 14,334 | 886 | 93 |
| 2025 and 2026 | 3,900 | 155 | 16 |

Sizes are extrapolated from about 300 sampled files. Companies with a quarterly XBRL against those
listed without one: Mar 2018 1,379 / 252, Jun 2018 1,302 / 341, Sep 2018 1,550 / 74, Dec 2018 1,586 / 35,
Mar 2019 1,378 / 225, Jun 2019 1,256 / 376, Sep 2019 1,511 / 95, Dec 2019 1,618 / 12, then nearly complete.
June 2022 dips to 2,579 files (3,130 the quarter before): 211 symbols with March and September 2022
XBRL have no June record. NSE does not list them in symbol mode either (3 checked).

### Known gaps

- Filings NSE lists without XBRL, and dead archive links (3 of 305 sampled gave 404).
- SME-index companies (listing rows, no XBRL) and life insurers.
- March 2018 is partial. June 2018 is the first full quarter, with about 340 companies missing.

## Merging and identity

- Both eras go into the same two files. The periods do not overlap in the listings (2024-12-31, then
  2025-03-31). Should one filing appear in both (same isin, nature, period, broadcast day and profit after
  tax), the Integrated Filing copy is kept. Anything else is kept as a version.
- `isin` comes from symbol_history at the period end, then the current NSE lists, then the filed
  value. The filed value is in the new column `isin_reported`. HINDALCO, for example, filed INE308A01020.
- `symbol` is mapped to the current one from symbol_history. Two symbols under one ISIN and
  company name take the symbol of the latest filing.
- Without `<data-dir>/symbol_history/nse.parquet` and `raw/ref/*EQUITY_L.csv` these fixes are weaker.

## Flags added in parser version 2

| flag | meaning |
|---|---|
| `ytd_only_filing` | Half-year-only filing beside one with the quarter. `is_reporting_period` set to false |
| `period_mislabelled` | Also demoted: labelled 6 months, but its amounts equal the quarter. Exclude it |
| `ytd_differs` | Also demoted: matches neither the quarter nor the year to date. Unresolved |
| `npa_ratio_zero` | Bank row with gross NPA ratio filed as 0. Treat as missing |
| `late_broadcast` | Legacy: broadcast more than 2 days after the file's own timestamp |
| `quarter_equals_ytd` | Quarter and year to date filed with identical amounts |
| `blank_period_dropped` | An all-zero period in the file was not emitted |
| `period_from_listing`, `ytd_start_inferred` | Legacy: the file's own dates contradict the listing |
| `pat_placeholder` | Profit after tax filed as 1 or 1000 rupees against a real profit before tax |
| `segment_pbt_mismatch` | Bank: profit before tax is over 25% away from its segment total |

No filed amount is changed. The first five and `scale_suspect` are recomputed from all filings on every build, so
`ytd_only_filing` can appear on an old row after a later filing: it is not strictly point in time.

## Wrong scale in the filing (2026-12-24)

Code: `pipeline/results/scale.py`, called from `store.cross_flags`, so it runs on stored rows in every
build and needs no raw XBRL.

`scale_suspect` now also means "off by a power of ten against the company's other filings". Amounts stay
as filed. Each row is compared, per month, with the newest version of the company's other periods within
460 days, in both natures for paid-up capital. It is set when any of these holds:

- income, expenses and paid-up capital (or capital and the share count implied by profit over EPS) are off
  by the same power of ten;
- income, expenses, depreciation and finance costs are all off by the same 100x or more, while capital and
  implied shares moved too;
- paid-up capital alone is off by a power of ten and does not agree with profit over EPS;
- paid-up capital is impossible: above 2 lakh crore, above 1 lakh crore without EPS to support it (Vodafone
  Idea, 1.08 lakh crore, is real), or under 1 lakh;
- a later version of the same period has the same amounts at another power of ten;
- the row contradicts itself (the older check in `parse.sanity_flags`).

A 100x move in income with unchanged capital is a real change (demergers, lumpy real estate) and is not
flagged. The flag covers the row, not a field: on 749 of the 1,022 new rows only paid-up capital is wrong and
the profit and loss amounts look right.

`ratio_too_small:<field>`: a bank ratio divided by 100 twice. The ratio is null, the NPA amounts stay. The test
uses only the same row: gross NPA ratio under 0.5% while the loans it implies would earn under 0.5% a year
(98% of the other rows earn 9% to 21%, the lowest 1%); CET1 under 3% in such a row, or in a profitable bank with a sound book. Lakshmi Vilas
(2019 and 2020) and Yes Bank (December 2019) did report CET1 near 1% and keep it. The filed value is not in our
file any more, only in the XBRL. Unlike `scale_suspect` this flag is kept, never recomputed, on stored rows.

Point in time, for `as_of` users:

- No value depends on a later filing. Ratio nulls come from the row alone.
- `scale_suspect` can appear on, or leave, an old row after a later filing, and `as_of` returns today's flags.
  A backtest that drops flagged rows therefore uses a little hindsight about filing errors, not about results.
- A company's newest or only filing has fewer neighbours, so some slips are flagged only a quarter later.

Build `data/fundamentals/build-20261224c` against `build-20261224b`: same 194,905 rows, keys and order.
1,022 rows (653 filings, 303 companies) gained `scale_suspect`, none lost it. 122 bank rows (68 filings, 9 banks)
gained `ratio_too_small`. Nulled: gross NPA 104, net NPA 104, CET1 114, additional tier 1 10, ROA 108. A second
build on its own output and a full `--reparse` from the archive both give an identical file.

Checked by hand against neighbouring quarters: 60 random newly flagged filings, 1 wrong (TNTELE). All 60 match the
raw XBRL, so the errors are in the filings. 30 random filings with nulled ratios, 0 wrong. Of 66 superseded
rows whose correction is an exact power of ten, 62 are found without looking at the correction, and no corrected
version is flagged.

Known limits: TNTELE filed 1,000x too high for most of 2021 to 2025, so a few of its correct rows are flagged and most of
the wrong ones are not. Capital that is wrong in most of a company's filings, below the impossible limits, is
missed. `research/quarterly-results/check_scale.py OLD NEW` prints the comparison and a sample to review.

## Full legacy backfill

The listing is already cached. Downloads resume where they stopped. Before building, put the symbol
history at `data/fundamentals/symbol_history/nse.parquet` (first command) and an NSE `EQUITY_L.csv` in
`data/fundamentals/raw/ref/`. The build only warns if the history is missing, and ISINs are then not corrected.

```
tej-bazaar pull-r2 --prefix symbol_history/nse.parquet --data-dir data/fundamentals --bucket tej-bazaar
tej-bazaar results fetch-legacy                              # only recent months are refetched
tej-bazaar results download-legacy --dry-run
tej-bazaar results download-legacy --sleep 0.25 --tolerate 2000
tej-bazaar results build --reparse                           # once, after both downloads
python research/quarterly-results/validate_external.py data/fundamentals/out/fundamentals/results/nse.parquet
```

About 3.7 GB transferred and 0.4 GB on disk. About 6.7 hours at a 0.25 s gap (0.30 s per file
measured on the 2025 run), 22 to 25 hours at 1 s. `--year 2018` limits a run to one filing year.

`validate_external.py` holds 38 headline numbers from company releases or press, with URLs.
