
from pathlib import Path
import pandas as pd
import math

# 1. Define project paths
PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

# 2. Load source and transformed datasets
payments = pd.read_csv(
    RAW_DIR / "olist_order_payments_dataset.csv"
)

orders = pd.read_csv(
    RAW_DIR / "olist_orders_dataset.csv"
)

summary = pd.read_csv(
    PROCESSED_DIR / "order_payment_summary.csv"
)

# 3. Reconcile payment totals
source_total = payments["payment_value"].sum()
transformed_total = summary["payment_total"].sum()

difference = source_total - transformed_total

print("===== PAYMENT RECONCILIATION =====")

print(f"Source payment total: R$ {source_total:,.2f}")
print(f"Transformed payment total: R$ {transformed_total:,.2f}")
print(f"Difference: R$ {difference:,.2f}")

# 4. Validate payment totals
if math.isclose(
    source_total,
    transformed_total,
    rel_tol=0,
    abs_tol=0.005
):
    print("PASS: Payment totals match")
else:
    print("FAIL: Payment totals do not match")

# 5. Validate row count
print("\n===== ROW COUNT VALIDATION =====")

if len(orders) == len(summary):
    print("PASS: Order row count preserved")
else:
    print("FAIL: Order row count mismatch")

# 6. Check duplicate order IDs
duplicates = summary["order_id"].duplicated().sum()

print("\nDuplicate order IDs:", duplicates)

if duplicates == 0:
    print("PASS: No duplicate order IDs")
else:
    print("FAIL: Duplicate order IDs found")

# 7. Investigate missing payments
print("\n===== MISSING PAYMENT INVESTIGATION =====")

missing_payments = summary[
    summary["payment_total"].isna()
]

print("Missing payment records:", len(missing_payments))

print(
    missing_payments[
        ["order_id", "order_status",
         "order_purchase_timestamp", "payment_total"]
    ].to_string(index=False)
)
