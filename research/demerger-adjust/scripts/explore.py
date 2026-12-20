import glob

import polars as pl

pl.Config.set_tbl_rows(200)
pl.Config.set_tbl_width_chars(260)
pl.Config.set_fmt_str_lengths(70)
C = "cache"
p = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(C + "/nse/year=*/*.parquet"))], how="diagonal_relaxed")
print(p.columns)
p = p.filter(pl.col("series").is_in(["EQ", "BE", "BZ"]))
a = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(C + "/actions/nse_*.parquet"))], how="diagonal_relaxed")
dm = a.filter(pl.col("type") == "demerger").unique(["symbol", "ex_date"]).sort("ex_date")
print("demergers", dm.height)
p = p.sort("symbol", "date").with_columns(pc=pl.col("close").shift(1).over("symbol"), pd=pl.col("date").shift(1).over("symbol"))
x = dm.join(p.select("symbol", "date", "series", "open", "high", "low", "close", "prev_close", "pc", "pd"), left_on=["symbol", "ex_date"], right_on=["symbol", "date"], how="left")
x = x.with_columns(raw=pl.col("close") / pl.col("pc") - 1, o=pl.col("open") / pl.col("pc"), bp=pl.col("prev_close") / pl.col("pc"))
x.write_parquet(C + "/demergers_x.parquet")
print(x.select("symbol", "ex_date", "series", "pc", "prev_close", "open", "close", pl.col("raw").round(3), pl.col("o").round(3), pl.col("bp").round(3), pl.col("raw_subject").str.slice(0, 50)))
