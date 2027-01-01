# tej-bazaar

> Free, open EOD data for Indian stock markets, NSE and BSE. Built from official exchange Bhavcopy. Published as partitioned Parquet on HuggingFace.

Part of the [TejHQ](https://github.com/tejhq) ecosystem.

> **Status:** NSE 2010 to today and BSE 2024-07-08 to today, live. A three-job GitHub Actions cron runs at 18:30 IST on trading days, with a 21:30 IST retry, and each run sweeps the last seven days so a late or missed run heals itself: `prices` folds the day into the year rollup and publishes to R2 and [`tejhq/indian-markets`](https://huggingface.co/datasets/tejhq/indian-markets); `derived` rebuilds corporate actions, symbol history, adjusted prices, metrics and the liquidity universe from full history; `delivery` adds NSE and BSE delivery quantity and delivery %. The first two jobs also pre-render the JSON that `api.tejhq.dev` serves at the edge. See [ROADMAP.md](./ROADMAP.md).

---

## What is this?

**tej-bazaar** ingests end-of-day OHLCV data for NSE and BSE listed instruments straight from the exchanges' official Bhavcopy, normalizes it, and publishes it as partitioned Parquet on HuggingFace.

- **Source:** NSE/BSE Bhavcopy (official, free, no auth)
- **Format:** Polars-friendly Parquet, Hive-partitioned by date
- **Latency:** End-of-day, published by 20:30 IST on trading days
- **License:** Code MIT. Data is exchange-published Bhavcopy, not covered by MIT. See [License](#license).

This repo is the **ingest pipeline**. [`tej-api`](../tej-api) serves the same parquet over REST at `api.tejhq.dev`.

---

## Coverage

| Exchange | Series | Instruments | Coverage |
|----------|--------|-------------|----------|
| NSE Equity | `EQ`, `BE`, `BZ` | ~2,300 / day | 2010-01-04 to today, ~4,100 trading days |
| BSE Equity | `A`, `B`, `T` | ~2,200 / day | 2024-07-08 to today |

### Coverage notes

NSE and BSE moved to the **SEBI CMTS bhavcopy format** in 2024. The pipeline detects the format per file and parses both the modern CMTS layout and the legacy NSE `SYMBOL/SERIES/TIMESTAMP` layout, which is how NSE coverage reaches back to 2010. Pre-2012 NSE rows carry no ISIN and no per-row trade count because the source never had them; those fields are null in the raw parquet rather than invented. Derived datasets (adjusted prices, symbol history, metrics) backfill the ISIN for symbols that traded on both the last legacy day and the first CMTS day, so corporate actions and rolling windows apply correctly back to 2010. Symbols that did not survive the cutover stay ISIN-less and are windowed by symbol.

Legacy BSE files identify instruments by numeric `SC_CODE` with no clean bridge to modern tickers, so BSE starts at the CMTS cutover.

### Instrument chains

A face value split, a scheme of arrangement or a re-listing issues a new ISIN for the same company, and the bhavcopy switches to it on the ex date. Roughly 590 NSE symbols have done this since 2010. Every derived tree partitions by an instrument chain rather than by raw ISIN: two ISIN intervals belong to the same chain when the same symbol moved from one to the other with at most 30 calendar days between the last day of the old and the first day of the new (`pipeline/instrument.py`). A symbol that vanished for longer and returned on a fresh ISIN is treated as a new instrument, which also covers ticker reuse by an unrelated company. Without this, a split factor never reached the old rows, the 52 week window restarted, and the name fell out of the liquidity universe for a full lookback. The `isin` column in every published file stays exactly as the exchange reported it; the chain is an internal partition key only.

### Output trees

Seven parquet trees are produced and published, each under its own top-level
prefix on R2 and HuggingFace, plus an F&O tree in a private bucket for the
paid API and a JSON tree for the API edge.

#### 1. Bhavcopy (`nse/`, `bse/`)

One rollup per exchange per year, `<ex>/year=YYYY/<ex>_YYYY.parquet`, sorted by `(symbol, date)` so single-symbol queries prune to a few row groups. The daily cron fetches one day, folds it into the current year's rollup, and deletes the daily file.

| Field | Type | Description |
|-------|------|-------------|
| `date` | Date | Trading date |
| `symbol` | Utf8 | Ticker (e.g. `RELIANCE`) |
| `series` | Utf8 | Exchange series code (NSE: `EQ`/`BE`/`BZ`, BSE: `A`/`B`/`T`) |
| `isin` | Utf8 | International Securities ID |
| `name` | Utf8 | Full instrument name |
| `open` / `high` / `low` / `close` | Float64 | OHLC |
| `last` | Float64 | Last traded price |
| `prev_close` | Float64 | Previous close |
| `volume` | Int64 | Total traded volume (shares) |
| `turnover` | Float64 | Total traded value (rupees) |
| `trades` | Int64 | Number of trades executed |

#### 2. Corporate actions (`actions/`)

One file per exchange per calendar year: `actions/<ex>_<YYYY>.parquet`.

| Field | Type | Description |
|-------|------|-------------|
| `exchange` | Utf8 | `NSE` or `BSE` |
| `symbol` | Utf8 | Ticker on `ex_date` |
| `isin` | Utf8 | ISIN as filed by the source, often one a later split retired. See below for the corrected copies |
| `company` | Utf8 | Issuer name |
| `ex_date` | Date | First trading day on which the price is ex the action |
| `record_date` | Date | Record date if reported, else null |
| `type` | Utf8 | One of `dividend`, `split`, `bonus`, `rights`, `buyback`, `demerger`, `merger`, `agm`, `other` |
| `ratio_num` / `ratio_den` | Int64 | Bonus / rights ratio numerator and denominator |
| `cash_amount` | Float64 | Per-share cash for dividends |
| `face_value_from` / `face_value_to` | Float64 | Face values for splits |
| `raw_subject` | Utf8 | Verbatim source description, kept for audit |

NSE files an action under the company's latest symbol and often an old ISIN. `actions_history/all.parquet`, the API and the HuggingFace copy carry the symbol and ISIN that traded on the last session before the ex date instead, with repeated rows removed (`tej-bazaar actions as-traded`). The `actions/` files on R2 stay as filed because the next run reads them back. `company` is always the latest name.

#### 3. Back-adjusted prices (`prices_adjusted/`)

One file per exchange per calendar year: `prices_adjusted/<ex>_<YYYY>.parquet`.
The cron also writes every year as one symbol-sorted file,
`prices_history/<ex>.parquet`, to R2 only (`--history-dir`); the API reads that
for ranges that span years.
`delivery_history/<ex>.parquet` and `actions_history/all.parquet` do the same
for delivery and corporate actions (`tej-bazaar combine`).

Same columns as the bhavcopy, plus:

| Field | Type | Description |
|-------|------|-------------|
| `adj_factor_cumulative` | Float64 | Product of factors of all corporate actions with ex_date > `date` for this instrument chain. `1.0` when no later actions. |
| `adj_close` | Float64 | `close * adj_factor_cumulative`; continuous through splits, bonuses, dividends. |

Factor conventions: split `fv_to / fv_from`; bonus N:M `M / (N + M)`; dividend `(prev_close - cash) / prev_close` with `prev_close` the close on the session before the ex date, looked up across the full price history so a next-year dividend is priced off its real prior close and not the 31 December one. When several payouts go ex the same day (final plus interim, a special dividend, InvIT interest plus return of capital) `cash_amount` is their sum, taken from the announcement text. Demergers carry `ex_open / prev_close` (or the ex-date close, for the few dates `pipeline/actions/curated.csv` marks `close`): the ex-date open is the price the market set for the parent without the spun-off business (NSE's special pre-open session discovers it, the normal pre-open did before that session existed), so `prev_close - ex_open` is the value that moved out. Noise-sized, missing or implausible cases stay at `1.0`; every decision is written by `actions adjust --demerger-dir` with its prices, V, factor and reason. Rights, buybacks and mergers carry factor `1.0`.

#### 4. Symbol history (`symbol_history/`)

One file per exchange: `symbol_history/<ex>.parquet`. Each row is one
contiguous interval during which an ISIN traded under a single symbol.

| Field | Type | Description |
|-------|------|-------------|
| `exchange` | Utf8 | `NSE` or `BSE` |
| `isin` | Utf8 | Stable instrument ID |
| `symbol` | Utf8 | Symbol active during the interval |
| `valid_from` | Date | First trading day of the interval |
| `valid_to` | Date | Last trading day of the interval |
| `trading_days` | Int64 | Number of trading days in the interval |

#### 5. Derived metrics (`metrics/`)

One file per exchange per calendar year: `metrics/<ex>_<YYYY>.parquet`, plus
`metrics/<ex>_latest.parquet` holding only the newest trading day so the API
screener can answer "today" with one small read. Rewritten every run. The
cron also writes one file per calendar month, `metrics/<ex>_YYYY-MM.parquet`,
sorted by date, to R2 only (`--slices-dir`); the screener reads those for
historical dates instead of scanning a whole year file.

HuggingFace gets a copy cut at the start of the current month (`tej-bazaar
hf-stage`): year files up to the previous month, no `_latest`. The same cut
applies to `universe/`. R2 and the API keep the daily files.

| Field | Type | Description |
|-------|------|-------------|
| `date`, `symbol`, `isin`, `adj_close` | (as above) | Carried for joining |
| `ret_1d` / `ret_5d` / `ret_21d` / `ret_63d` / `ret_126d` / `ret_252d` | Float64 | Simple price returns over N trading days |
| `ret_ytd` | Float64 | Return since first trading day of `date`'s calendar year |
| `high_52w` / `low_52w` | Float64 | Max / min `adj_close` over last 252 trading days |
| `pct_off_52w_high` / `pct_off_52w_low` | Float64 | `adj_close / high_52w - 1` and `adj_close / low_52w - 1` |
| `avg_vol_20d` / `avg_vol_60d` | Float64 | Rolling mean of raw `volume` |
| `avg_turnover_20d` | Float64 | Rolling mean of raw `turnover` |

Rolling windows require a full window of prior history; bootstrap rows are
null at that horizon rather than computed off a partial window.

#### 6. Liquidity universe (`universe/`)

One file per exchange: `universe/<ex>_liquid.parquet`. Every month, on the
first trading day, instruments are ranked by trailing 63-trading-day mean
turnover and the top 500 are kept. Membership uses only data available on
the rebalance date, so a name that later delisted still appears in the
months it qualified for. This is a survivorship-bias-free backtest universe.

| Field | Type | Description |
|-------|------|-------------|
| `exchange` | Utf8 | `NSE` or `BSE` |
| `rebalance_date` | Date | First trading day of the month |
| `valid_to` | Date | Day before the next rebalance |
| `rank` | Int64 | 1 = highest trailing turnover |
| `symbol`, `isin`, `name` | Utf8 | As in force on `rebalance_date` |
| `avg_turnover_63d` | Float64 | Trailing mean turnover, rupees |

`liquid100`, `liquid250` and `liquid500` are `rank <= N` filters over the same rows.

#### 7. Delivery (`delivery/nse/`, `delivery/bse/`)

How much of each day's traded quantity was delivered rather than squared off
intraday. Same layout as the bhavcopy: one rollup per exchange per year,
`delivery/<ex>/year=YYYY/<ex>_YYYY.parquet`, sorted by `(symbol, date)`.
Neither source has an ISIN; join to `nse/` or `bse/` on `(date, symbol, series)`.

- `delivery/nse/`, from 2010, from NSE's security-wise delivery position file
  (`MTO_DDMMYYYY.DAT`, published around 16:30 IST). Only `EQ` rows: the file
  carries no `BE`/`BZ` rows, which settle entirely by delivery anyway.
- `delivery/bse/`, from 2024-07-08 like `bse/`, from BSE's gross deliverables
  file (`SCBSEALLDDMM.zip`, published around 18:15 to 20:30 IST), `A`/`B`/`T`
  rows. The file is keyed by scrip code, which the same day's bhavcopy maps to
  the symbol and series in `bse/`.

| Field | Type | Description |
|-------|------|-------------|
| `date` | Date | Trading date |
| `symbol` | Utf8 | Ticker |
| `series` | Utf8 | NSE: `EQ`, BSE: `A`/`B`/`T` |
| `volume` | Int64 | Quantity traded; equals `volume` in `nse/` or `bse/` |
| `delivery_qty` | Int64 | Deliverable quantity, gross (NSE: across client level) |
| `delivery_pct` | Float64 | `delivery_qty / volume` in percent, as the exchange publishes it (two decimals) |

#### 8. F&O (`fo/nse/`, private bucket, not on HuggingFace)

NSE equity derivatives end-of-day bhavcopy: one row per contract per day for
index and stock futures and options (and India VIX futures where NSE listed
them), from 2010. `tej-bazaar fo backfill` reads both source formats (legacy
`fo{DD}{MMM}{YYYY}bhav.csv` before 2024-07-08, UDiFF after) into one schema;
on 2024-07-05, when NSE published both, every row matches. Same layout as
`nse/`: `fo/nse/year=YYYY/nse_YYYY.parquet`, sorted by `(symbol, date)`.
The cron's `fo` job writes it to the bucket in the `FO_BUCKET` repo variable,
not to the public bucket or HF: F&O is served through the paid tej-api tiers.
The pipeline is MIT, so you can build the same tree yourself from NSE.

| Field | Type | Description |
|-------|------|-------------|
| `date` | Date | Trading date |
| `instrument` | Utf8 | `FUTIDX`, `FUTSTK`, `OPTIDX`, `OPTSTK`, `FUTIVX` |
| `symbol` | Utf8 | Underlying, e.g. `NIFTY`, `RELIANCE` |
| `expiry` | Date | Contract expiry |
| `strike` | Float64 | Strike price; null for futures |
| `option_type` | Utf8 | `CE`, `PE` (`CA`, `PA` for American-style stock options before 2011); null for futures |
| `open`, `high`, `low`, `close` | Float64 | Day's prices |
| `settle_price` | Float64 | Exchange settlement price |
| `contracts` | Int64 | Contracts traded |
| `turnover` | Float64 | Traded value in rupees (legacy files give lakhs to two decimals, so rupee precision is about 1,000) |
| `open_interest` | Int64 | Open interest in units of the underlying |
| `oi_change` | Int64 | Change in open interest |
| `last`, `prev_close`, `underlying` | Float64 | UDiFF only (2024-07-08 on), null before |
| `trades`, `lot_size` | Int64 | UDiFF only, null before |

#### 8b. F&O stats (`fo_stats/`, private bucket)

One file per year, `fo_stats/nse_<YYYY>.parquet`, one row per `(date, symbol, expiry)`, built by `tej-bazaar fo stats --year Y` from the F&O tree and served at `/v1/fo/stats/{symbol}`. Sorted by symbol with 5,000-row groups so a one-symbol read skips the rest.

| Field | Notes |
|-------|-------|
| `kind` | `index` or `stock` |
| `is_nearest` | Nearest expiry with any contract that day, often a weekly option expiry |
| `ce_oi`, `pe_oi`, `ce_oi_change`, `pe_oi_change`, `ce_contracts`, `pe_contracts` | Option totals for the expiry; CA/PA before 2011 count as CE/PE |
| `pcr_oi`, `pcr_volume` | `pe / ce` by open interest and by contracts, null when the CE side is 0 |
| `max_pain` | Strike minimising `sum(ce_oi * max(0, S - K) + pe_oi * max(0, K - S))` over the expiry's strikes |
| `strikes` | Strikes with open interest |
| `fut_settle`, `fut_settle_change`, `fut_oi`, `fut_oi_change`, `fut_contracts` | The expiry's future; change against the previous session's settle of the same contract (the previous year's last week is read for January) |
| `buildup` | Settle up and OI up `long_buildup`, down and up `short_buildup`, up and down `short_covering`, down and down `long_unwinding`; null when either is unchanged |
| `underlying`, `basis` | From 2024-07-08; `basis = fut_settle - underlying` |
| `rollover_pct` | Futures OI outside the nearest futures expiry as a percent of all futures OI that day |
| `atm_iv` | IV at the strike nearest the forward, call and put averaged when both traded |
| `iv_skew` | IV of the put nearest delta -0.25 minus IV of the call nearest delta 0.25; null when either is more than 0.1 away |

#### 8c. Option IV and Greeks (`fo_greeks/`, private bucket)

One file per year, `fo_greeks/nse_<YYYY>.parquet`, written by the same `fo stats` run, one row per option contract that traded that day (contracts > 0, close > 0, not on its expiry day). Sorted by symbol with 20,000-row groups. Served as extra fields on `/v1/fo/chain` and `/v1/fo/contract`.

Black-76 on the forward of the option's own expiry: the same-expiry future's close when it traded, else its settle; with no future, put-call parity at the strike where call and put are closest (`forward_source`). Time is calendar days to expiry over 365, the rate is the RBI repo rate in force that day (`pipeline/fo_greeks.py`), and CA/PA are treated as European. `iv` is null when the close is outside the no-arbitrage bounds. `delta` and `gamma` are against the forward, `theta` per calendar day, `vega` per volatility point. Illiquid strikes print stale closes, so filter on `contracts` before trusting a wing.

#### 8d. F&O by symbol and month (`fo_months/`, private bucket)

`fo_months/nse/<YYYY-MM>/<SYMBOL>.parquet`: every contract of one symbol in one month, futures included, with the F&O columns and `iv`, `delta`, `gamma`, `theta`, `vega` joined in. Same rows as `fo/` and `fo_greeks/`, in files small enough (mostly under 100 KB) for tej-api to fetch whole when it answers `/v1/fo/chain`. `fo stats` writes the year it runs for. The `fo-months` workflow rebuilds past years.

`fo_futures/nse_<YYYY>.parquet` is written alongside: every symbol's futures for the year, about 3 MB, for `/v1/fo/futures`.

#### 9. API edge JSON (`api/v1/`, R2 only)

`tej-bazaar export-json` pre-renders the tej-api free tier as static JSON:
`api/v1/ohlcv/<ex>/<SYMBOL>.json` (full history per symbol),
`api/v1/snapshot/<ex>/<DATE>.json` and `api/v1/actions/<SYMBOL>.json`.
The Cloudflare Worker in front of `api.tejhq.dev` serves and slices these
directly, so free-tier requests never reach DuckDB. Not mirrored to HuggingFace.
`api/v1/status.json` sits beside them: `tej-bazaar status write` records the
trading date and publish times of the last run, served keyless at
`api.tejhq.dev/v1/status` as the freshness signal.

---

## Use the data

### From HuggingFace (recommended)

The dataset card at [huggingface.co/datasets/tejhq/indian-markets](https://huggingface.co/datasets/tejhq/indian-markets) is `hf/README.md` in this repo, uploaded by the daily cron with `publish --card`. Its `configs` block gives the viewer one tab per tree.

```python
import polars as pl
from huggingface_hub import hf_hub_download

p = hf_hub_download(
    "tejhq/indian-markets",
    "nse/year=2025/nse_2025.parquet",
    repo_type="dataset",
)
df = pl.read_parquet(p)
```

Or the whole tree with DuckDB:

```sql
SELECT *
FROM read_parquet('hf://datasets/tejhq/indian-markets/nse/**/*.parquet', union_by_name=true)
WHERE symbol = 'RELIANCE' AND date >= '2025-01-01';
```

### From local parquet (after running the pipeline yourself)

```python
import polars as pl
df = pl.read_parquet("data/out/nse/year=2025/nse_2025.parquet")
```

### Via REST API

```bash
curl "https://api.tejhq.dev/v1/ohlcv/nse/RELIANCE?from=2025-01-01&to=2025-04-30"
```

Docs at [tejhq.dev/docs](https://tejhq.dev/docs). Python SDK: `pip install tejhq`.

---

## Run it yourself

Requires Python 3.11+.

```bash
git clone https://github.com/tejhq/tej-bazaar
cd tej-bazaar
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

### CLI commands

| Command | What it does |
|---------|--------------|
| `tej-bazaar fetch DATE` | Run full pipeline for one trading date |
| `tej-bazaar fetch DATE --exchange BSE` | BSE instead of default NSE |
| `tej-bazaar fetch DATE --exchange both` | Both exchanges |
| `tej-bazaar backfill --from D --to D` | Range; skips weekends + NSE/BSE holidays automatically |
| `tej-bazaar backfill --from D --to D --exchange both` | Range, both exchanges |
| `tej-bazaar delivery backfill --from D --to D` | NSE delivery quantity and % into `data/out/delivery/nse/`, one second between downloads (`--sleep`); also every date `data/out/nse/` has (`--prices-dir`), as the calendar misses special weekend sessions; 2010 to today is about 4,150 files and 90 minutes |
| `tej-bazaar delivery backfill --from D --to D --exchange BSE` | The same for BSE into `data/out/delivery/bse/`, plus every date `data/out/bse/` has; each day also needs that day's bhavcopy, reused from `data/raw/bse/` or downloaded; 2024-07-08 to today is about 570 days, two files each, and 25 minutes |
| `tej-bazaar fo backfill --from D --to D` | NSE F&O bhavcopy, both formats, into `data/out/fo/nse/`; same day selection and `--sleep` as `delivery backfill`; about 0.5 MB of parquet per day |
| `tej-bazaar actions fetch --year 2024 --exchange both` | Pull NSE+BSE corporate actions for a calendar year (annual rolling file) |
| `tej-bazaar actions reparse --actions-dir data/out/actions` | Rewrite stored action files in place, re-extracting cash, ratio and face values from `raw_subject`; idempotent, the cron runs it before adjust |
| `tej-bazaar actions adjust --year 2024 --exchange NSE` | Compute back-adjusted prices from bhavcopy + actions (single year) |
| `tej-bazaar actions adjust --all-years --exchange both` | Re-adjust every year on disk (cron default; needed when future actions land) |
| `tej-bazaar symbol-history build --exchange both` | Per-ISIN symbol-history intervals across the full price series |
| `tej-bazaar metrics build --all-years --exchange both` | Returns (1d/5d/21d/63d/126d/252d/YTD) + rolling 52w hi/lo + 20d/60d avg vol + 20d avg turnover; also writes `<ex>_latest.parquet`, and monthly `<ex>_YYYY-MM.parquet` slices with `--slices-dir` |
| `tej-bazaar universe build --exchange both` | Monthly top-500 by trailing 63-day turnover, point-in-time, one file per exchange |
| `tej-bazaar export-json --only ohlcv,snapshot` | Pre-render tej-api free-tier JSON under `data/api/api/v1/`; `--snapshot-years all` for a one-time seed |
| `tej-bazaar reconcile --from D --to D --top 50` | Compare local adjusted closes against Yahoo Finance via `yfinance` (needs the `reconcile` extra) |
| `tej-bazaar compact --year YYYY --exchange both --from-r2 --refresh` | Fold daily files into the year rollup on R2, dedupe by `(symbol, date)` |
| `tej-bazaar publish --dry-run` | List local parquet files; no upload |
| `tej-bazaar publish --repo tejhq/indian-markets` | Push to HuggingFace (needs `HF_TOKEN`) |
| `tej-bazaar publish --card hf/README.md` | Push parquet and upload the dataset card as the repo README |
| `tej-bazaar publish-r2 --data-dir data/out` | Push parquet and JSON to R2, ETag-deduped (needs `R2_ENDPOINT`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`) |
| `tej-bazaar pull-r2 --prefix nse/ --prefix actions/` | Seed a local `data/out` from R2, local files win |
| `tej-bazaar r2-prune --prefix nse/year=2026/month=` | Delete a key prefix on R2, refuses bucket-root prefixes |
| `tej-bazaar status write --stage prices --trading-date D --out data/status/api/v1/status.json` | Write the pipeline freshness record served keyless at `api.tejhq.dev/v1/status`; `--stage derived` adds `derived_published_at` |
| `tej-bazaar info` | Inventory of local parquet on disk |
| `tej-bazaar version` | Print version |

Common flags: `--out-dir PATH` (parquet output, default `data/out/`), `--raw-dir PATH` (downloaded CSV cache, default `data/raw/`), `--skip-existing/--overwrite` (backfill resume behaviour, default skip).

### Quick smoke test

```bash
tej-bazaar fetch 2025-04-30 --exchange both
tej-bazaar info
pytest
```

### Pipeline

```
NSE/BSE Bhavcopy (official EOD, SEBI CMTS format)
  → fetch (HTTP, browser headers, idempotent)
  → parse (CSV → Polars, normalized 14-column schema)
  → transform (filter equity series, dedupe, validate prices)
  → write (parquet, zstd)
  → compact (fold into one rollup per exchange per year, sorted by symbol, date)
  → publish (R2 with ETag dedup, HuggingFace with content-hash dedup)
  → export-json (per-symbol OHLCV and per-date snapshots for the API edge)

NSE/BSE corporate actions (REST API, BSE scrip-master ISIN lookup)
  → fetch (per-year annual file, idempotent)
  → parse (classify split / bonus / dividend / rights / merger)
  → reparse (re-extract cash, ratio and face values from raw_subject; same-day payouts summed)
  → resolve ISIN via symbol-history (handles post-merger ISIN drift)
  → factors (split: fv_to/fv_from, bonus: d/(n+d), dividend: 1 - cash/prev_close with prev_close from full history; demerger: ex_open/prev_close with noise and sanity skips; rights, buyback, merger: 1.0)
  → back-adjust (per instrument chain reverse cumprod, polars partition + numpy searchsorted)
  → metrics (returns, 52w hi/lo, avg volume and turnover)
  → universe (monthly top-500 by trailing turnover, point-in-time)

NSE security-wise delivery position file (MTO, official EOD)
  → fetch (HTTP, browser headers, one second between downloads, idempotent)
  → parse (checked against the file's own record count and total, EQ rows)
  → write, compact, publish (delivery/nse/, same as the bhavcopy)

BSE gross deliverables file (SCBSEALL, official EOD)
  → fetch (the zip, then the day's bhavcopy for its scrip codes; one second between downloads, idempotent)
  → parse (both files checked for the trade date, rows named by the bhavcopy, A/B/T rows)
  → write, compact, publish (delivery/bse/, same as the bhavcopy)
```

### Daily cron

`.github/workflows/daily.yml`, 18:30 IST on weekdays with a 21:30 IST retry, three jobs:

Each run sweeps the last seven calendar days rather than one date, because GitHub starts a scheduled run late, by four hours and more, and a start past 18:30 UTC is already the next day in IST. A run that asked for the wrong date used to write nothing and still go green, which is how 24 and 25 September 2026 went missing. Days already present are skipped, so the sweep is cheap and any gap fills itself. `tej-bazaar check-sessions` then fails the run when a session that the exchange calendar says traded is neither newly fetched nor already published past its due hour, and the alert job fires.

- `prices`: sweep the recent bhavcopies, publish, refresh the year rollup, prune dailies, export and publish edge JSON, write `api/v1/status.json`, publish to HuggingFace with the dataset card (`--card hf/README.md`). Skips cleanly on holidays.
- `derived`: pull full history from R2, refresh corporate actions, rebuild symbol history, reparse actions, rebuild adjusted prices, metrics (year files, `_latest`, and R2-only month slices under `data/api/metrics`) and universe into `data/derived/`, publish that directory only (to HF through `hf-stage`, which cuts metrics and universe at the month start), then rewrite `status.json` with `derived_published_at`. A failure here publishes nothing stale and fails the run, so GitHub emails on it. Only the NSE corporate-actions website fetch is allowed to fail, falling back to the history already on R2.
- `delivery`: after `prices`, and even when it failed, fetch NSE's and BSE's delivery files for the same seven days, fold them into the `delivery/nse/` and `delivery/bse/` year rollups on R2 and publish to HuggingFace. A file still missing at its due hour, 18:00 IST for NSE and 21:00 IST for BSE, gets a `::warning::` and the next run's sweep fetches it; `check-sessions --grace 3` fails the run once a session is still missing at that hour three trading days later.

Manual runs: `gh workflow run daily-bhavcopy -f date=YYYY-MM-DD`, `-f from=D -f to=D` to backfill a range, or `-f lookback=30` to widen the sweep. Set the `ALERT_WEBHOOK_URL` secret for Discord or Slack failure pings.

### Verification vs Yahoo Finance

Adjusted closes for the top 50 NSE names (by mean daily turnover) over
2024-01-01 → 2026-05-06 reconcile against Yahoo's `Adj Close` as follows
(full run in [reconcile_report.md](./reconcile_report.md), 2026-09-08):

- **96.88% of row-comparisons within ±1%** (25,329 daily closes across 48
  symbols; TATAMOTORS and ZOMATO have no continuous Yahoo series across
  their renames). The previous report on the same range was 88.79%; the
  gain came from instrument chains, the full-history `prev_close` lookup
  and summed same-day dividends.
- Forty-six symbols reconcile at 98.96% to 100%. The two exceptions are
  Yahoo-side: TRENT (Yahoo applies the 1:2 bonus on 2026-01-01, the
  exchange ex-date is 2026-06-04) and ITC (Yahoo scales history for the
  January 2025 hotels demerger; this report predates demerger scaling
  here, which now applies a 0.946 factor on that date).
- Yahoo's dividend factor `1 - cash / prev_close` equals the NSE
  convention `(prev_close - cash) / prev_close`, so the dividend formula
  is not a source of difference.
- Run `tej-bazaar reconcile --top 50 --from D --to D --tolerance 1.0` to
  reproduce. Yahoo is fetched through `yfinance`
  (`pipeline/reconcile/yahoo.py`), imported lazily so the pipeline itself
  never pulls pandas; install it via the optional `reconcile` extra:
  `pip install -e ".[reconcile]"`.

The pipeline skips market holidays using the dated list in `pipeline/nse_calendar.py` (NSE and BSE share trading days), which also holds special sessions such as budget days and Muhurat trading. 2010 to 2026 were checked against the files NSE published for every date. Add each new year from NSE's holiday circular; until then every weekday counts as a session, a holiday just 404s, and `check-sessions` warns instead of failing.

---

## Roadmap

See [ROADMAP.md](./ROADMAP.md) for the full plan.

- [x] **Phase 1**: NSE pipeline (fetch, parse, transform, parquet write, CLI)
- [x] **Phase 2**: BSE pipeline, HuggingFace publish, GitHub Actions cron
- [x] **Phase 3**: R2 mirror, split cron with failure alerts, edge JSON export
- [x] **Phase 3.5**: Legacy NSE format, coverage back to 2010
- [x] **Phase 3.6**: Per-year rollups sorted by `(symbol, date)`
- [x] **Phase 4**: Corporate actions, adjusted close, symbol history, Yahoo reconciliation
- [x] **Phase 5**: Derived metrics (returns, 52w hi/lo, avg volume and turnover)
- [x] **Phase 5.5**: Point-in-time liquidity universe
- [ ] **Phase 6**: SDKs. Python shipped as `tejhq` 0.3.0 on PyPI; TypeScript client built in `tej-sdk-ts` (0.1.0), not yet on npm

---

## Contributing

PRs welcome. If you find data quality issues, missing stocks, or holiday gaps, open an issue.

---

## License

Code: **MIT** (see [LICENSE](./LICENSE)).

Data: derived from NSE/BSE bhavcopy and corporate action files that the exchanges publish openly. The MIT licence does not cover the data, and TejHQ holds no exchange licence, so it cannot grant rights on the exchanges' behalf. Free for personal and research use; check NSE and BSE terms before redistribution or commercial use.

---

## Part of TejHQ

TejHQ is building developer-first financial data infrastructure for India.

- 🌐 [tejhq.dev](https://tejhq.dev)
- 🤗 [HuggingFace dataset](https://huggingface.co/datasets/tejhq/indian-markets)
- 💬 Discussions tab for questions

> *Tej: sharp, fast, bright. Just like the data should be.*
