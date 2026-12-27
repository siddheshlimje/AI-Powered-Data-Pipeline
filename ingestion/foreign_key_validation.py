
import pandas as pd
from pathlib import Path

# Step 1: Locate project and data folders
PROJECT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_DIR / "data" / "raw" / "olist"

# Step 2: Load required datasets
orders = pd.read_csv(DATA_DIR / "olist_orders_dataset.csv")
customers = pd.read_csv(DATA_DIR / "olist_customers_dataset.csv")
order_items = pd.read_csv(DATA_DIR / "olist_order_items_dataset.csv")
products = pd.read_csv(DATA_DIR / "olist_products_dataset.csv")
sellers = pd.read_csv(DATA_DIR / "olist_sellers_dataset.csv")
payments = pd.read_csv(DATA_DIR / "olist_order_payments_dataset.csv")
reviews = pd.read_csv(DATA_DIR / "olist_order_reviews_dataset.csv")

# Step 3: Define relationships
relationships = [
    (orders, "customer_id", customers, "customer_id", "Orders -> Customers"),
    (order_items, "order_id", orders, "order_id", "Order Items -> Orders"),
    (order_items, "product_id", products, "product_id", "Order Items -> Products"),
    (order_items, "seller_id", sellers, "seller_id", "Order Items -> Sellers"),
    (payments, "order_id", orders, "order_id", "Payments -> Orders"),
    (reviews, "order_id", orders, "order_id", "Reviews -> Orders"),
]

# Step 4: Validate foreign keys
print("\n========== FOREIGN KEY VALIDATION ==========")

for child, child_key, parent, parent_key, name in relationships:

    valid_parent_keys = set(parent[parent_key].dropna())

    # Find non-null child keys without a matching parent
    invalid_records = child[
        child[child_key].notna()
        & ~child[child_key].isin(valid_parent_keys)
    ]

    missing_keys = child[child_key].isna().sum()

    print(f"\nRelationship: {name}")
    print("Total records:", len(child))
    print("Missing foreign keys:", missing_keys)
    print("Invalid foreign keys:", len(invalid_records))

    if len(invalid_records) > 0:
        print("Sample invalid values:")
        print(invalid_records[child_key].head(5).tolist())
    else:
        print("Status: All non-null foreign keys matched!")

print("\n========== VALIDATION COMPLETED ==========")
