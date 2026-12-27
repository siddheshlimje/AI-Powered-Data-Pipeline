"""Publish one verified Olist snapshot. Preview is local and does not import AWS clients."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import sys
from decimal import Decimal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9a-f]{8}")
FILES = ["olist_" + name + "_dataset.csv" for name in
         ["customers","geolocation","order_items","order_payments","order_reviews",
          "orders","products","sellers"]] + ["product_category_name_translation.csv"]
COLS = ["order_id","order_item_id","order_purchase_timestamp","price","freight_value"]
BLOCK = ["BlockPublicAcls","IgnorePublicAcls","BlockPublicPolicy","RestrictPublicBuckets"]


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def checksum(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1048576),b""):
            h.update(chunk)
    return base64.b64encode(h.digest()).decode()


def snapshot(data, full, feature=None):
    folder = data/"orchestration"
    reports = sorted(folder.glob("verified_*.json"),key=lambda p:p.stat().st_mtime_ns)
    if not reports:
        raise ValueError("No verified_*.json from Exercise 27 found in data/orchestration")
    if feature and not ID.fullmatch(feature):
        raise ValueError("Invalid feature run ID")
    report = read(folder/f"verified_{feature}.json" if feature else reports[-1])
    fid, qid = report["features"],report["quality"]
    if not all(ID.fullmatch(x) for x in [fid,qid]) or (feature and feature != fid):
        raise ValueError("Unexpected run IDs")
    quality = read(data/"quality/reports"/qid/"quality_summary.json")
    features = read(data/"machine_learning/runs"/fid/"feature_report.json")
    if (features["quality_run_id"] != qid or features["validation_status"] != "PASSED"
        or quality["run_id"] != qid or not quality["published"]
        or quality["pipeline_status"] not in ("PASSED","PASSED_WITH_WARNINGS")
        or report["quality_status"] != quality["pipeline_status"]):
        raise ValueError("Quality or feature lineage mismatch")
    parts = sorted((data/"quality/validated"/qid).rglob("part-*.parquet"))
    if not parts:
        raise ValueError("No validated Parquet parts")
    df = pd.concat([pq.ParquetFile(p).read(columns=COLS).to_pandas() for p in parts],ignore_index=True)
    if (len(df) != quality["valid_records_including_warnings"] or df.empty
        or df.isna().any().any() or df.duplicated(["order_id","order_item_id"]).any()):
        raise ValueError("Row count, missing value or order-item key check failed")
    df["sales_month"] = pd.to_datetime(df.order_purchase_timestamp,utc=True).dt.strftime("%Y-%m")
    for field in ["price","freight_value"]:
        def cents(x):
            v = Decimal(str(x))*100
            if not v.is_finite() or v < 0 or v != v.to_integral_value():
                raise ValueError("Expected nonnegative amounts with at most two decimal places")
            return int(v)
        df[field] = df[field].map(cents).astype("int64")
    monthly = df.groupby("sales_month",as_index=False).agg(
        orders=("order_id","nunique"),items=("order_item_id","size"),
        merchandise_cents=("price","sum"),freight_cents=("freight_value","sum"))
    totals = {name:int(monthly[name].sum()) for name in monthly.columns[1:]}
    if (totals["orders"] != df.order_id.nunique() or totals["items"] != len(df)
        or totals["merchandise_cents"] != Decimal(quality["target_sales"])*100
        or totals["freight_cents"] != df.freight_value.sum()):
        raise ValueError("Month, order or money reconciliation failed")
    mode = "full" if full else "summary"
    work = data/"cloud28"/fid/mode
    work.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pandas(monthly,preserve_index=False),work/"monthly.parquet",compression="snappy")
    if not pd.read_parquet(work/"monthly.parquet").equals(monthly):
        raise ValueError("Local Parquet verification failed")
    prefix = f"olist28/{fid}/{mode}"
    objects = {f"{prefix}/curated/monthly/monthly.parquet":work/"monthly.parquet"}
    if full:
        for i,p in enumerate(parts):
            objects[f"{prefix}/processed/validated/part-{i:05}.parquet"] = p
        for name in FILES:
            objects[f"{prefix}/raw/olist/{name}"] = data/"raw/olist"/name
    entries = []
    for k,p in objects.items():
        if not p.is_file() or not p.stat().st_size or p.is_symlink() or not p.resolve().is_relative_to(data.resolve()):
            raise ValueError(f"Missing, empty or unexpected input: {p}")
        entries.append(dict(key=k,bytes=p.stat().st_size,sha256_base64=checksum(p)))
    manifest = dict(feature_run=fid,quality_run=qid,quality_status=report["quality_status"],
                    mode=mode,months=len(monthly),totals=totals,objects=entries)
    (work/"manifest.json").write_text(json.dumps(manifest,indent=2),encoding="utf-8")
    return work,prefix,objects,manifest


def sql(bucket,prefix):
    table = "olist28.monthly_"+prefix.split("/")[1]+"_"+prefix.split("/")[-1]
    return f"""CREATE DATABASE IF NOT EXISTS olist28;

CREATE EXTERNAL TABLE IF NOT EXISTS {table} (
  sales_month string, orders bigint, items bigint, merchandise_cents bigint, freight_cents bigint
)
STORED AS PARQUET
LOCATION 's3://{bucket}/{prefix}/curated/monthly/';

SELECT count(*) AS months, sum(orders) AS orders, sum(items) AS items,
       sum(merchandise_cents) AS merchandise_cents, sum(freight_cents) AS freight_cents
FROM {table};

SELECT sales_month, orders, items, merchandise_cents / 100.0 AS merchandise_brl,
       freight_cents / 100.0 AS freight_brl
FROM {table} ORDER BY sales_month;
"""


def upload(s3,bucket,owner,region,work,prefix,objects,manifest):
    base = dict(Bucket=bucket,ExpectedBucketOwner=owner)
    location = s3.get_bucket_location(**base)["LocationConstraint"] or "us-east-1"
    if location != region:
        raise ValueError(f"Bucket region {location} differs from {region}")
    config = s3.get_public_access_block(**base)["PublicAccessBlockConfiguration"]
    if not all(config.get(flag) for flag in BLOCK):
        raise ValueError("Enable all four bucket Block Public Access controls first")
    entries = list(manifest["objects"])
    meta = work/"manifest.json"
    entries.append(dict(key=prefix+"/manifest.json",bytes=meta.stat().st_size,sha256_base64=checksum(meta)))
    for entry in entries:  # manifest is the last object, after all data is verified
        key = entry["key"]
        path = objects.get(key,meta)
        params = dict(base,Key=key)
        try:
            with path.open("rb") as stream:
                s3.put_object(**params,Body=stream,IfNoneMatch="*",ChecksumSHA256=entry["sha256_base64"],
                              ServerSideEncryption="AES256")
        except Exception as exc:
            if getattr(exc,"response",{}).get("ResponseMetadata",{}).get("HTTPStatusCode") != 412:
                raise
        info = s3.head_object(**params,ChecksumMode="ENABLED")
        if info["ContentLength"] != entry["bytes"] or info.get("ChecksumSHA256") != entry["sha256_base64"]:
            raise ValueError("Object differs. Stopped without overwriting: "+key)
        print("Verified",key)


def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--full",action="store_true",help="Include 9 current raw CSVs and validated order items")
    ap.add_argument("--bucket")
    ap.add_argument("--region",default="ap-south-1")
    ap.add_argument("--profile",default="olist")
    ap.add_argument("--feature-run")
    ap.add_argument("--upload",action="store_true")
    args=ap.parse_args()
    if args.bucket and not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]",args.bucket):
        ap.error("Use a lowercase bucket name with letters, digits and hyphens")
    if args.upload and not args.bucket:
        ap.error("--upload requires --bucket")
    work,prefix,objects,m=snapshot(DATA,args.full,args.feature_run)
    print("Feature run:",m["feature_run"],"| quality:",m["quality_status"],"| months:",m["months"])
    print("Expected Athena totals:",m["totals"])
    for entry in m["objects"]:
        print(entry["key"],entry["bytes"],"bytes")
    print("Total data bytes:",sum(e["bytes"] for e in m["objects"]))
    print("Local files:",work)
    if args.bucket:
        (work/"athena.sql").write_text(sql(args.bucket,prefix),encoding="utf-8")
        print("Athena SQL:",work/"athena.sql")
    if not args.upload:
        print("PREVIEW PASSED. No AWS requests made.")
        return
    import boto3
    session=boto3.Session(profile_name=args.profile,region_name=args.region)
    who=session.client("sts").get_caller_identity()
    if who["Arn"].endswith(":root"):
        raise ValueError("Use a limited IAM role or IAM user for this lab")
    upload(session.client("s3"),args.bucket,who["Account"],args.region,work,prefix,objects,m)
    print("S3 VERIFICATION PASSED",f"s3://{args.bucket}/{prefix}/")


if __name__=="__main__":
    main()
