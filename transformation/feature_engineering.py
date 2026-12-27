
from pathlib import Path
import pandas as pd

# 1. Define project paths
PROJECT_DIR = Path(__file__).resolve().parents[1]

PROCESSED_DIR = PROJECT_DIR / "data" / "processed"
CURATED_DIR = PROJECT_DIR / "data" / "curated"

CURATED_DIR.mkdir(parents=True, exist_ok=True)

# 2. Load processed order data
df = pd.read_csv(
    PROCESSED_DIR / "order_payment_summary.csv"
)

print("Original rows:", len(df))
print("Original columns:", len(df.columns))

# 3. Convert timestamp columns to datetime
date_columns = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]

for column in date_columns:
    df[column] = pd.to_datetime(
        df[column],
        errors="coerce"
    )

# 4. Create purchase date features
df["purchase_year"] = (
    df["order_purchase_timestamp"].dt.year
)

df["purchase_month"] = (
    df["order_purchase_timestamp"].dt.month
)

df["purchase_day"] = (
    df["order_purchase_timestamp"].dt.day
)

df["purchase_day_name"] = (
    df["order_purchase_timestamp"].dt.day_name()
)

# 5. Calculate delivery duration in days
df["delivery_days"] = (
    df["order_delivered_customer_date"]
    - df["order_purchase_timestamp"]
).dt.total_seconds() / 86400

# 6. Calculate approval duration in hours
df["approval_hours"] = (
    df["order_approved_at"]
    - df["order_purchase_timestamp"]
).dt.total_seconds() / 3600

# 7. Calculate delivery delay using calendar dates
df["delivery_delay_days"] = (
    df["order_delivered_customer_date"].dt.normalize()
    - df["order_estimated_delivery_date"].dt.normalize()
).dt.days

# 8. Create late delivery flag
df["is_late_delivery"] = pd.Series(
    pd.NA,
    index=df.index,
    dtype="Int64"
)

valid_delivery = (
    df["order_status"].eq("delivered")
    & df["delivery_delay_days"].notna()
)

df.loc[valid_delivery, "is_late_delivery"] = (
    df.loc[valid_delivery, "delivery_delay_days"] > 0
).astype(int)

# 9. Identify missing payment records
df["is_payment_missing"] = (
    df["payment_total"].isna().astype(int)
)

# 10. Print feature statistics
print("\n===== FEATURE ENGINEERING RESULTS =====")

print("Final rows:", len(df))
print("Final columns:", len(df.columns))

print(
    "Average delivery days:",
    round(df.loc[valid_delivery, "delivery_days"].mean(), 2)
)

print(
    "Late deliveries:",
    df["is_late_delivery"].eq(1).sum()
)

print(
    "On-time deliveries:",
    df["is_late_delivery"].eq(0).sum()
)

print(
    "Unknown delivery outcomes:",
    df["is_late_delivery"].isna().sum()
)

print(
    "Negative delivery durations:",
    df["delivery_days"].lt(0).sum()
)

print(
    "Negative approval durations:",
    df["approval_hours"].lt(0).sum()
)

print("\nMissing payment order details:")

print(
    df.loc[
        df["is_payment_missing"].eq(1),
        ["order_id", "order_status"]
    ].to_string(index=False)
)

# 11. Save curated dataset
output_path = CURATED_DIR / "order_features.csv"

df.to_csv(output_path, index=False)

print("\nSaved successfully to:", output_path)
