"""NSE event disclosures: bulk/block deals, insider trades (SEBI PIT Reg 7),
SAST Reg 29 (company filings and depository SDD) and Reg 31 pledges.

NSE only. Output is one parquet per dataset per year under
`events/<dataset>/year=YYYY/<dataset>_YYYY.parquet`, published to the private
bucket only (never HF, never the public bucket).
"""
