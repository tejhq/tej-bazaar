"""NSE shareholding pattern summary history (promoter, public, DR and employee
trust percentages per quarter, Dec 2015 onward) from the per-symbol listing API.

Raw JSON per symbol under `<data-dir>/raw/shareholding/nse/`, one parquet at
`<data-dir>/out/fundamentals/shareholding/nse.parquet`. XBRL is not parsed here.
"""
