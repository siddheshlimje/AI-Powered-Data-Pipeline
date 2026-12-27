import argparse
import base64
import csv
import hashlib
import io
import json
import re
import sqlite3

from contextlib import closing
from pathlib import Path

import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[1] / "data" / "cloud28"

BUCKET = "REPLACE-WITH-YOUR-BUCKET"

ID = re.compile(r"[0-9]{8}_[0-9]{6}_[0-9a-f]{8}")

FIELDS = [
    "orders",
    "items",
    "merchandise_cents",
    "freight_cents"
]


SQL = """
WITH history AS (
    SELECT *,
        LAG(sales_month) OVER (
            ORDER BY sales_month
        ) AS prev_month,

        LAG(merchandise_cents) OVER (
            ORDER BY sales_month
        ) AS prev_sales

    FROM monthly
)

SELECT
    sales_month,
    orders,
    items,

    ROUND(
        merchandise_cents / 100.0, 2
    ) AS merchandise_brl,

    ROUND(
        freight_cents / 100.0, 2
    ) AS freight_brl,

    ROUND(
        merchandise_cents / 100.0
        / NULLIF(orders, 0), 2
    ) AS merchandise_per_order_brl,

    CASE
        WHEN date(
            prev_month || '-01', '+1 month'
        ) = sales_month || '-01'

        THEN ROUND(
            100.0 * (
                merchandise_cents - prev_sales
            ) / NULLIF(prev_sales, 0), 2
        )
    END AS sales_growth_pct,

    ROUND(
        SUM(merchandise_cents) OVER (
            ORDER BY sales_month
            ROWS UNBOUNDED PRECEDING
        ) / 100.0, 2
    ) AS cumulative_merchandise_brl

FROM history

ORDER BY sales_month
"""


def fetch(profile, region, prefix, local_manifest, key):

    import boto3

    session = boto3.Session(
        profile_name=profile,
        region_name=region
    )

    who = session.client(
        "sts"
    ).get_caller_identity()

    if who["Arn"].endswith(":root"):
        raise ValueError(
            "Sign in with your pipeline IAM user."
        )

    client = session.client("s3")

    def get(k):

        response = client.get_object(
            Bucket=BUCKET,
            Key=k,
            ExpectedBucketOwner=who["Account"]
        )

        with closing(response["Body"]) as body:
            return body.read()

    if get(prefix + "/manifest.json") != local_manifest:
        raise ValueError(
            "S3 manifest differs from local publication."
        )

    return get(key)


def analyze(raw, manifest, entry, out):

    digest = base64.b64encode(
        hashlib.sha256(raw).digest()
    ).decode()

    if (
        len(raw) != entry["bytes"]
        or digest != entry["sha256_base64"]
    ):
        raise ValueError(
            "Parquet size or checksum mismatch."
        )

    table = pq.ParquetFile(
        io.BytesIO(raw)
    ).read()

    if table.column_names != ["sales_month", *FIELDS]:
        raise ValueError(
            "Unexpected monthly schema."
        )

    with closing(sqlite3.connect(":memory:")) as db:

        db.execute("""
            CREATE TABLE monthly (
                sales_month TEXT PRIMARY KEY NOT NULL,
                orders INTEGER NOT NULL,
                items INTEGER NOT NULL,
                merchandise_cents INTEGER NOT NULL,
                freight_cents INTEGER NOT NULL
            )
        """)

        for row in table.to_pylist():

            if not re.fullmatch(
                r"[0-9]{4}-(0[1-9]|1[0-2])",
                str(row["sales_month"])
            ):
                raise ValueError("Invalid month")

            if any(
                type(row[f]) is not int or row[f] < 0
                for f in FIELDS
            ):
                raise ValueError(
                    "Invalid count or amount"
                )

            db.execute(
                "INSERT INTO monthly VALUES (?,?,?,?,?)",
                tuple(
                    row[f] for f in table.column_names
                )
            )

        totals = db.execute("""
            SELECT
                COUNT(*),
                SUM(orders),
                SUM(items),
                SUM(merchandise_cents),
                SUM(freight_cents)
            FROM monthly
        """).fetchone()

        expected = (
            manifest["months"],
            *(manifest["totals"][f] for f in FIELDS)
        )

        if not totals[0] or totals != expected:
            raise ValueError(
                "SQL totals differ from manifest."
            )

        result = db.execute(SQL)

        names = [
            x[0] for x in result.description
        ]

        rows = result.fetchall()

    with out.open(
        "w",
        newline="",
        encoding="utf-8-sig"
    ) as file:

        writer = csv.writer(file)

        writer.writerow(names)

        writer.writerows(rows)

    print(
        "Months, orders, items, merchandise cents, freight cents:",
        totals
    )

    print(*names, sep=" | ")

    for row in rows:
        print(*row, sep=" | ")

    print("CSV:", out)


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--s3",
        action="store_true"
    )

    parser.add_argument(
        "--profile",
        default="olist-pipeline"
    )

    parser.add_argument(
        "--region",
        default="ap-south-1"
    )

    parser.add_argument("--feature-run")

    args = parser.parse_args()

    files = [
        p for p in ROOT.glob("*/summary/manifest.json")
        if ID.fullmatch(p.parents[1].name)
        and args.feature_run in (
            None,
            p.parents[1].name
        )
    ]

    if not files:
        raise SystemExit(
            "No matching summary. "
            "Run the Exercise 28-E preview first."
        )

    path = max(
        files,
        key=lambda p: p.stat().st_mtime_ns
    )

    fid = path.parents[1].name

    prefix = f"olist28/{fid}/summary"

    key = prefix + "/curated/monthly/monthly.parquet"

    local = path.read_bytes()

    m = json.loads(local)

    if (
        m["feature_run"] != fid
        or m["mode"] != "summary"
        or len(m["objects"]) != 1
        or m["objects"][0]["key"] != key
        or m["quality_status"] not in (
            "PASSED",
            "PASSED_WITH_WARNINGS"
        )
    ):
        raise ValueError(
            "Unexpected publication manifest."
        )

    source = "s3" if args.s3 else "local"

    print("Source:", source, "| Feature run:", fid)

    if args.s3:

        raw = fetch(
            args.profile,
            args.region,
            prefix,
            local,
            key
        )

    else:

        raw = (
            path.parent / "monthly.parquet"
        ).read_bytes()

    analyze(
        raw,
        m,
        m["objects"][0],
        path.parent / f"monthly_kpis_{source}.csv"
    )

    print(source.upper(), "SQL VALIDATION PASSED")


if __name__ == "__main__":
    main()