"""NSE quarterly results: P&L headline facts per filing from Integrated Filing
XBRL (in-capmkt taxonomy), Q4 FY25 onward, standalone and consolidated, every
version kept for point-in-time use.

Raw listing JSON and the zstd XBRL archive live under
`<data-dir>/raw/results/nse/` (private, never published). Outputs:
`<data-dir>/out/fundamentals/results/nse.parquet` and `nse_filings.parquet`.
"""
