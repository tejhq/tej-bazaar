"""Mirror every object under a prefix of an R2 bucket into a local directory."""

import os
import sys
from pathlib import Path

import boto3

bucket, prefix, dest = sys.argv[1], sys.argv[2], Path(sys.argv[3])
s3 = boto3.client("s3", endpoint_url=f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com",
                  aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
                  region_name="auto")
n = 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
    for o in page.get("Contents", []):
        p = dest / o["Key"]
        p.parent.mkdir(parents=True, exist_ok=True)
        s3.download_file(bucket, o["Key"], str(p))
        print(o["Key"], o["Size"], o["LastModified"].isoformat())
        n += 1
print(n, "objects")
