
from pathlib import Path
import pandas as pd

# 1. Define project paths
PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

# 2. Load orders and payments
orders = pd.read_csv(RAW_DIR / "olist_orders_dataset.csv")
payments = pd.read_csv(RAW_DIR / "olist_order_payments_dataset.csv")

print("Orders rows:", len(orders))
print("Payment rows:", len(payments))

# 3. Aggregate payments to one row per order
payments_agg = (
    payments
    .groupby("order_id", as_index=False)
    .agg(
        payment_total=("payment_value", "sum"),
        payment_record_count=("payment_sequential", "count"),
        payment_types=(
            "payment_type",
            lambda values: ", ".join(sorted(values.dropna().unique()))
        )
    )
)

print("Aggregated payment rows:", len(payments_agg))

# 4. Join aggregated payments to orders
order_summary = orders.merge(
    payments_agg,
    on="order_id",
    how="left",
    validate="one_to_one"
)

# 5. Check the result
print("\nFinal order summary rows:", len(order_summary))
print("Unique order IDs:", order_summary["order_id"].nunique())

print("\nMissing payment totals:")
print(order_summary["payment_total"].isna().sum())

print("\nSample output:")
print(
    order_summary[
        ["order_id", "order_status", "payment_total",
         "payment_record_count", "payment_types"]
    ].head(10)
)

# 6. Save the result
output_path = PROCESSED_DIR / "order_payment_summary.csv"
order_summary.to_csv(output_path, index=False)

print("\nSaved successfully to:", output_path)
