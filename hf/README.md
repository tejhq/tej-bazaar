---
license: other
license_name: exchange-public-data
license_link: https://github.com/tejhq/tej-bazaar#license
pretty_name: TejHQ Indian Markets
language:
  - en
tags:
  - finance
  - india
  - nse
  - bse
  - ohlcv
  - stocks
  - equity
  - corporate-actions
  - adjusted-close
  - backtesting
task_categories:
  - time-series-forecasting
  - tabular-classification
size_categories:
  - 10M<n<100M
configs:
  - config_name: nse
    data_files: "nse/year=*/nse_*.parquet"
    default: true
  - config_name: bse
    data_files: "bse/year=*/bse_*.parquet"
  - config_name: actions
    data_files: "actions/*_????.parquet"
  - config_name: prices_adjusted
    data_files: "prices_adjusted/*_????.parquet"
  - config_name: demerger_factors
    data_files: "demerger_factors/*.parquet"
  - config_name: symbol_history
    data_files: "symbol_history/*.parquet"
  - config_name: metrics
    data_files: "metrics/*_????.parquet"
  - config_name: universe
    data_files: "universe/*_liquid.parquet"
  - config_name: delivery_nse
    data_files: "delivery/nse/year=*/nse_*.parquet"
  - config_name: delivery_bse
    data_files: "delivery/bse/year=*/bse_*.parquet"
---

# NSE and BSE stock data, end of day, since 2010

Daily prices for every **NSE** and **BSE** listed equity as parquet, built from the exchanges' official bhavcopy: raw and split, bonus, dividend and demerger adjusted prices, corporate actions, symbol history, delivery %, returns and rolling stats, and a universe that keeps delisted stocks.

> **This dataset trails by one to two months.** It stops at the end of the month before last. For data up to the last close, use the API:
>
> - **No key:** daily prices and corporate actions for any stock.
> - **Free key:** adjusted prices, delivery % and the latest quarterly results, 1,000 calls a day. **[Get a free key](https://tejhq.dev/keys?utm_source=huggingface&utm_medium=dataset&utm_campaign=free-key)**
> - **Retail, ₹599 a month:** these same files up to the last close, plus NSE futures and options since 2010. **[See what Retail adds](https://tejhq.dev/fo?utm_source=huggingface&utm_medium=dataset&utm_campaign=retail)**

```python
# pip install tejhq
from tej import Client

rows = Client().ohlcv("RELIANCE", "nse", "2026-01-01", "2026-12-24")            # no key
adj = Client(api_key="tej_live_...").adjusted("RELIANCE", "nse", "2020-01-01", "2026-12-24")  # free key
```

Offline history needs nothing but this page: see [Quickstart](#quickstart).

## What is here

Seven parquet trees, plus a `demerger_factors` sidecar that logs how each demerger was priced. Rows dated on or after the first day of the previous month are left out, and corporate actions follow the same rule by `ex_date`. Symbol history is published in full. The pipeline runs every trading day, so a month's rows appear here once the month after it has ended.

## Coverage

| Exchange | Series | Instruments | Coverage |
|----------|--------|-------------|----------|
| NSE | `EQ`, `BE`, `BZ` | ~2,300 / day | 2010-01-04 to the end of the month before last, ~4,100 trading days |
| BSE | `A`, `B`, `T` | ~2,200 / day | 2024-07-08 to the end of the month before last |

NSE and BSE both moved to the SEBI CMTS bhavcopy format on 2024-07-08. The pipeline parses both the modern CMTS layout and the legacy NSE layout, which is how NSE reaches back to 2010. Legacy BSE files identify instruments by numeric scrip code with no clean bridge to modern tickers, so BSE starts at the cutover.

Derived trees are computed per instrument chain, not per raw ISIN: when a face value split or re-listing issues a new ISIN under the same symbol within 30 days, adjustment factors, rolling windows and universe eligibility carry across the change. The `isin` column always holds the value the exchange reported on that day.

Pre-2012 NSE rows carry no `isin` and no `trades` because the source never had them. They are null in the raw tree rather than invented. The derived trees backfill the ISIN for symbols that traded continuously across the 2012 cutover so corporate actions and rolling windows apply back to 2010; symbols that did not survive the cutover stay ISIN-less and are windowed by symbol.

## The seven trees

Pick a config in the viewer above to browse each one.

### 1. `nse/`, `bse/`: raw bhavcopy

One rollup per exchange per year: `<ex>/year=YYYY/<ex>_YYYY.parquet`. The current year's file holds rows up to the end of the month before last.

| Field | Type | Notes |
|-------|------|-------|
| `date` | date | Trading date |
| `symbol` | string | Ticker, e.g. `RELIANCE` |
| `series` | string | Exchange series code |
| `isin` | string | ISIN; null before 2012 on NSE |
| `name` | string | Full instrument name |
| `open`, `high`, `low`, `close` | float64 | Prices in INR |
| `last` | float64 | Last traded price |
| `prev_close` | float64 | Previous close |
| `volume` | int64 | Shares traded |
| `turnover` | float64 | Value traded, INR |
| `trades` | int64 | Trade count; null before 2012 on NSE |

### 2. `actions/`: corporate actions

One file per exchange per year: `actions/<ex>_YYYY.parquet`. NSE from 2010, BSE from 2024. Only actions with `ex_date` before the first day of the previous month; announced actions with a later ex date are on the API.

| Field | Type | Notes |
|-------|------|-------|
| `exchange` | string | `NSE` or `BSE` |
| `symbol` | string | Ticker on `ex_date` |
| `isin` | string | As reported by the source |
| `company` | string | Issuer name |
| `ex_date` | date | First day the price trades ex the action |
| `record_date` | date | Null when not reported |
| `type` | string | `dividend`, `split`, `bonus`, `rights`, `buyback`, `demerger`, `merger`, `agm`, `other` |
| `ratio_num`, `ratio_den` | int64 | Bonus and rights ratio |
| `cash_amount` | float64 | Per-share cash for dividends |
| `face_value_from`, `face_value_to` | float64 | For splits |
| `raw_subject` | string | Verbatim source text, kept for audit |

### 3. `prices_adjusted/`: back-adjusted prices

One file per exchange per year, up to the end of the month before last. Every raw bhavcopy column, plus:

| Field | Type | Notes |
|-------|------|-------|
| `adj_factor_cumulative` | float64 | Product of factors of all actions with `ex_date` after this row, per instrument chain. `1.0` when none. |
| `adj_close` | float64 | `close * adj_factor_cumulative`. Continuous through splits, bonuses and dividends. |

Dividend factor follows the NSE convention, `(prev_close - cash) / prev_close`, with `prev_close` taken from the session before the ex date across the full history; several payouts on one ex date are summed.

Demergers are scaled by `ex_open / prev_close`. On a demerger ex date the exchange prices the parent without the spun-off business: since 2023 in a special pre-open call auction whose discovered price is the day's open, before that in the normal pre-open. So `V = prev_close - ex_open` is the value per parent share that moved out, and history before the ex date is scaled by `(prev_close - V) / prev_close`. For RELIANCE on 2023-07-20 that gives V = 261.85, the deemed price NSE set for Jio Financial Services, and a factor of 0.908; for ITC on 2025-01-06, V = 26.00 (ITC Hotels at 1:10); for SIEMENS on 2025-04-07, V = 2,478.15 (Siemens Energy India). A demerger is left unscaled, and logged, when the drop at the open is within 2.5 times the stock's own trailing opening-gap volatility or under 1%, when the open is at or above the previous close, when the factor would be below 0.02, when the close and the open disagree by more than about 28%, or when there is no session within 5 days of the ex date or within 10 days before it. Same-day dividends and bonuses are taken out before V is computed. Rows the corporate-actions feed types as `demerger` are scaled, and so are demergers it files as "Scheme Of Arrangement" when they are on a list checked against public sources; other schemes are not. Every decision, applied or not, is in `demerger_factors/`: `isin`, `chain_isin`, `symbol`, `ex_date`, the previous close and ex-date open and close used, `gap_sigma`, `value` (V), `factor`, `method`, `status` (`adjusted` or `skipped`) and `reason` (`deep` flags a factor under 0.3 that was still applied).

Rights issues, buybacks and mergers are still not scaled.

Reconciled at 96.88% within 1% of Yahoo Finance adjusted close across 25,329 daily comparisons on 48 symbols, measured before demergers were scaled; the two outliers then were TRENT (Yahoo applies a bonus on the wrong date) and ITC (Yahoo scaled the hotels demerger into history and this series did not). Yahoo derives its own spin-off factor, so demerger dates can still differ slightly from it.

### 4. `symbol_history/`: which symbol an ISIN traded under, and when

One file per exchange. Each row is one contiguous interval.

| Field | Type | Notes |
|-------|------|-------|
| `exchange` | string | `NSE` or `BSE` |
| `isin` | string | Stable instrument ID |
| `symbol` | string | Symbol active during the interval |
| `valid_from`, `valid_to` | date | First and last trading day |
| `trading_days` | int64 | Days in the interval |

### 5. `metrics/`: returns and rolling stats

One file per exchange per year, up to the last trading day of the month before last. Computed on `adj_close`; volume and turnover on raw values. Daily metrics, including the newest trading day, are on the API (`/v1/metrics`, `/v1/screener`) with a Retail or Quant key.

| Field | Type | Notes |
|-------|------|-------|
| `date`, `symbol`, `isin`, `adj_close` | | Carried for joining |
| `ret_1d`, `ret_5d`, `ret_21d`, `ret_63d`, `ret_126d`, `ret_252d` | float64 | Simple returns over N trading days |
| `ret_ytd` | float64 | Since the first trading day of the year |
| `high_52w`, `low_52w` | float64 | Max and min `adj_close` over 252 trading days |
| `pct_off_52w_high`, `pct_off_52w_low` | float64 | `adj_close / high_52w - 1`, `adj_close / low_52w - 1` |
| `avg_vol_20d`, `avg_vol_60d` | float64 | Rolling mean of raw volume |
| `avg_turnover_20d` | float64 | Rolling mean of raw turnover |

Rolling fields are null until a full window of history exists. No partial windows.

### 6. `universe/`: point-in-time liquidity universe

One file per exchange: `universe/<ex>_liquid.parquet`. On the first trading day of each month, instruments are ranked by trailing 63-trading-day mean turnover and the top 500 are kept. Membership uses only data available on the rebalance date, so a name that later delisted still appears in the months it qualified for. This file holds rebalances up to the month before last; the last two months' lists are on the API (`/v1/universe`).

| Field | Type | Notes |
|-------|------|-------|
| `exchange` | string | `NSE` or `BSE` |
| `rebalance_date` | date | First trading day of the month |
| `valid_to` | date | Day before the next rebalance |
| `rank` | int64 | 1 = highest trailing turnover |
| `symbol`, `isin`, `name` | string | As in force on `rebalance_date` |
| `avg_turnover_63d` | float64 | Trailing mean turnover, INR |

`liquid100`, `liquid250` and `liquid500` are `rank <= N` filters over the same rows.

### 7. `delivery/nse/`, `delivery/bse/`: delivery quantity and delivery %

One rollup per exchange per year, `delivery/<ex>/year=YYYY/<ex>_YYYY.parquet`, up to the end of the month before last. No ISIN in either source; join to `nse/` or `bse/` on `(date, symbol, series)`.

- `delivery/nse/`: NSE's security-wise delivery position file, 2010 onwards. `EQ` rows only: the source has no `BE`/`BZ` rows, which settle entirely by delivery.
- `delivery/bse/`: BSE's gross deliverables file, 2024-07-08 onwards like `bse/`, `A`/`B`/`T` rows.

| Field | Type | Notes |
|-------|------|-------|
| `date` | date | Trading date |
| `symbol` | string | Ticker |
| `series` | string | NSE: `EQ`, BSE: `A`/`B`/`T` |
| `volume` | int64 | Quantity traded; equals `volume` in `nse/` or `bse/` |
| `delivery_qty` | int64 | Deliverable quantity |
| `delivery_pct` | float64 | `delivery_qty / volume` in percent, as the exchange publishes it |

## Quickstart

### Polars, full history of one symbol

```python
import polars as pl

df = (
    pl.scan_parquet("hf://datasets/tejhq/indian-markets/nse/year=*/nse_*.parquet")
    .filter(pl.col("symbol") == "RELIANCE")
    .collect()
)
```

### DuckDB, adjusted close joined to the universe

```sql
SELECT p.date, p.symbol, p.adj_close
FROM read_parquet('hf://datasets/tejhq/indian-markets/prices_adjusted/nse_2024.parquet') p
JOIN read_parquet('hf://datasets/tejhq/indian-markets/universe/nse_liquid.parquet') u
  ON u.isin = p.isin
 AND p.date BETWEEN u.rebalance_date AND u.valid_to
WHERE u.rank <= 100
ORDER BY p.date, p.symbol;
```

### `datasets`

```python
from datasets import load_dataset

nse = load_dataset("tejhq/indian-markets", "nse")
actions = load_dataset("tejhq/indian-markets", "actions")
```

### REST

```bash
curl "https://api.tejhq.dev/v1/ohlcv/nse/RELIANCE?from=2024-01-01&to=2024-12-31"
```

The API is current to the latest trading day. No key needed for prices, snapshots, actions and the pipeline status at `/v1/status`. Adjusted prices, delivery and symbol history need a free key from [tejhq.dev/keys](https://tejhq.dev/keys?utm_source=huggingface&utm_medium=dataset&utm_campaign=rest). Daily metrics, the current universe, batch, resolve, the screener, NSE F&O and whole-file downloads up to the latest close (`/v1/bulk`) need a Retail or Quant key.

## Caveats

- This dataset stops at the end of the month before last. On the API, same-day rows usually land between 19:00 and 22:00 IST; fetching earlier returns the previous session. `/v1/status` carries `trading_date`, the honest answer to what is current.
- Bhavcopy occasionally carries anomalies (close outside `[low, high]`, zero-volume rows). The pipeline drops those before publishing.
- Corporate action feeds are messy at the source. `type = other` keeps events the classifier could not place, with the original text in `raw_subject`.
- `actions.isin` is as reported and can be a stale post-merger ISIN. The adjusted tree resolves it; join on `symbol_history` if you need the same.

## Source and license

- **Source:** NSE and BSE official EOD bhavcopy and corporate action feeds, published publicly by the exchanges.
- **Pipeline:** [github.com/tejhq/tej-bazaar](https://github.com/tejhq/tej-bazaar), MIT. Every tree here is reproducible from it.
- **Data:** The MIT licence covers the code, not the data. The data is derived from exchange-published files and TejHQ holds no exchange licence, so it cannot grant rights on the exchanges' behalf. Free for personal and research use; check NSE and BSE terms before redistribution or commercial use.

Part of [TejHQ](https://tejhq.dev/?utm_source=huggingface&utm_medium=dataset&utm_campaign=footer): open, free, end-of-day market data for India. Build log on the [blog](https://tejhq.dev/blog?utm_source=huggingface&utm_medium=dataset&utm_campaign=footer).
