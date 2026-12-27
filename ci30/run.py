"""Run from the project root with Python 3.12 and the Exercise 28 dependencies."""
import argparse
import csv
import json
import re
import sys
import unittest
import zipfile
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLOUD = ROOT / "cloud28"
sys.path.insert(0, str(CLOUD))
import pandas as pd
import publish
import test_preview


def check_dashboard(file, manifest):
    """Reconcile the dashboard input with the Exercise 28 summary manifest."""
    totals = dict(orders=0, items=0, merchandise_cents=0, freight_cents=0)
    previous = ""
    with file.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows or len(rows) != manifest["months"]:
        raise ValueError("Unexpected number of months")
    for row in rows:
        month = row["sales_month"]
        if not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month) or month <= previous:
            raise ValueError("Invalid, repeated or unordered month")
        previous = month
        orders, items = int(row["orders"]), int(row["items"])
        if not 0 < orders <= items:
            raise ValueError("Invalid order/item counts")
        totals["orders"] += orders
        totals["items"] += items
        for name in ("merchandise", "freight"):
            amount = Decimal(row[name + "_brl"]) * 100
            if not amount.is_finite() or amount < 0 or amount != int(amount):
                raise ValueError("Invalid currency amount")
            totals[name + "_cents"] += int(amount)
        if Decimal(row["cumulative_merchandise_brl"]) * 100 != totals["merchandise_cents"]:
            raise ValueError("Cumulative sales mismatch in " + month)
    if totals != manifest["totals"]:
        raise ValueError("Dashboard totals differ from publication manifest")
    return totals


class Pipeline(unittest.TestCase):
    def setUp(self):
        sample = test_preview.TestSnapshot()
        self.addCleanup(sample.doCleanups)
        sample.setUp()
        self.data = sample.d
        self.part = next(self.data.rglob("part-*.parquet"))
        self.df = pd.read_parquet(self.part)
        self.file = self.data / "dashboard.csv"
        self.file.write_text("sales_month,orders,items,merchandise_brl,freight_brl,cumulative_merchandise_brl\n"
                             "2018-01,1,2,20.01,4,20.01\n2018-02,1,1,1,2,21.01\n", encoding="utf8")

    def reject(self, message):
        self.df.to_parquet(self.part, index=False)
        with self.assertRaisesRegex(ValueError, message):
            publish.snapshot(self.data, False)

    def test_duplicate_line(self):
        self.df.iloc[1] = self.df.iloc[0]
        self.reject("order-item key")

    def test_missing_price(self):
        self.df.loc[0, "price"] = None
        self.reject("missing value")

    def test_negative_freight(self):
        self.df.loc[0, "freight_value"] = Decimal("-1.00")
        self.reject("nonnegative")

    def test_missing_partition(self):
        self.part.unlink()
        with self.assertRaisesRegex(ValueError, "No validated Parquet"):
            publish.snapshot(self.data, False)

    def test_wrong_run(self):
        path = next(self.data.rglob("feature_report.json"))
        obj = json.loads(path.read_text())
        obj["quality_run_id"] = "different"
        path.write_text(json.dumps(obj))
        self.reject("lineage")

    def test_wrong_sales(self):
        self.df.loc[0, "price"] = Decimal("10.01")
        self.reject("reconciliation")

    def test_dashboard(self):
        manifest = publish.snapshot(self.data, False)[3]
        self.assertEqual(check_dashboard(self.file, manifest)["items"], 3)

    def test_corrupt_running_total(self):
        manifest = publish.snapshot(self.data, False)[3]
        self.file.write_text(self.file.read_text().replace("21.01", "21.02"))
        with self.assertRaisesRegex(ValueError, "Cumulative"):
            check_dashboard(self.file, manifest)


def local_check():
    file = ROOT / "dashboard/data/monthly_sales.csv"
    candidates = sorted((ROOT/"data/cloud28").glob("*/summary/monthly_kpis_s3.csv"),
                        key=lambda p: p.stat().st_mtime_ns)
    if not candidates:
        raise ValueError("No Exercise 28-F S3 export found")
    latest = candidates[-1]
    if file.read_bytes() != latest.read_bytes():
        raise ValueError("Dashboard input differs from latest S3 export. Check Exercise 29-A.")
    manifest = json.loads(latest.with_name("manifest.json").read_text(encoding="utf-8-sig"))
    print("DASHBOARD PASSED", latest.parents[1].name, check_dashboard(file, manifest))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dashboard", action="store_true")
    parser.add_argument("--package", action="store_true")
    args = parser.parse_args()
    suite = unittest.TestSuite(unittest.defaultTestLoader.loadTestsFromTestCase(cls)
                               for cls in (test_preview.TestSnapshot, Pipeline))
    if not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful():
        sys.exit(1)
    if args.dashboard:
        local_check()
    if args.package:
        files = ["cloud28/publish.py", "cloud28/test_preview.py", "cloud28/requirements.txt",
                 "ci30/run.py", "ci30/README.md"]
        target = ROOT/"build/olist-publisher.zip"
        target.parent.mkdir(exist_ok=True)
        with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as z:
            for file in files:
                z.write(ROOT/file, file)
        with zipfile.ZipFile(target) as z:
            if z.testzip() or z.namelist() != files:
                raise ValueError("Package verification failed")
        print("PACKAGE PASSED", target)
    print("EXERCISE 30 PASSED")
