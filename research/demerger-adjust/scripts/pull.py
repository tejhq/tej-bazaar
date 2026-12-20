import os
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

CACHE = Path(__file__).resolve().parents[1] / "cache"
PREFIXES = sys.argv[1:] or ["nse/", "actions/nse_", "prices_adjusted/nse_", "symbol_history/nse", "actions_history/"]

s3 = boto3.client(
    "s3",
    endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
    aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
    region_name="auto",
    config=Config(retries={"max_attempts": 10, "mode": "standard"}),
)
for pre in PREFIXES:
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="tej-bazaar", Prefix=pre):
        for o in page.get("Contents", []):
            dst = CACHE / o["Key"]
            if dst.exists() and dst.stat().st_size == o["Size"]:
                continue
            dst.parent.mkdir(parents=True, exist_ok=True)
            for i in range(6):
                try:
                    s3.download_file("tej-bazaar", o["Key"], str(dst))
                    break
                except Exception as e:
                    print("retry", o["Key"], type(e).__name__)
                    time.sleep(3 * (i + 1))
            print(o["Key"], o["Size"])
