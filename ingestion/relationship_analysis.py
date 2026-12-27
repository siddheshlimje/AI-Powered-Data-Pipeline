
import pandas as pd
from pathlib import Path

# Find project directory
PROJECT_DIR = Path(__file__).resolve().parents[1]

# Locate Olist data
DATA_DIR = PROJECT_DIR / "data" / "raw" / "olist"

# Define datasets
datasets = {
    "orders": ("olist_orders_dataset.csv", "order_id"),
    "customers": ("olist_customers_dataset.csv", "customer_id"),
    "products": ("olist_products_dataset.csv", "product_id"),
    "sellers": ("olist_sellers_dataset.csv", "seller_id"),
}

print("========== DATASET ROW COUNTS ==========")

# Check the size of every CSV
for file_path in DATA_DIR.glob("*.csv"):
    df = pd.read_csv(file_path, low_memory=False)
    print(f"{file_path.name}: {len(df)} rows")

print("\n========== PRIMARY KEY VALIDATION ==========")

# Check primary key uniqueness
for name, (filename, primary_key) in datasets.items():

    df = pd.read_csv(DATA_DIR / filename)

    total_records = len(df)
    unique_records = df[primary_key].nunique()
    missing_keys = df[primary_key].isnull().sum()
    duplicate_keys = df[primary_key].duplicated().sum()

    print(f"\nDataset: {name}")
    print("Total records:", total_records)
    print("Unique keys:", unique_records)
    print("Missing keys:", missing_keys)
    print("Duplicate keys:", duplicate_keys)

print("\n========== ANALYSIS COMPLETED ==========")
