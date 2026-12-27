
import pandas as pd
from pathlib import Path

# =====================================
# STEP 1: DEFINE PROJECT PATHS
# =====================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)


# =====================================
# STEP 2: LOAD SOURCE DATASETS
# =====================================

orders = pd.read_csv(RAW_DIR / "olist_orders_dataset.csv")

customers = pd.read_csv(RAW_DIR / "olist_customers_dataset.csv")

order_items = pd.read_csv(RAW_DIR / "olist_order_items_dataset.csv")

products = pd.read_csv(RAW_DIR / "olist_products_dataset.csv")

sellers = pd.read_csv(RAW_DIR / "olist_sellers_dataset.csv")


print("All five datasets loaded successfully!")


# =====================================
# STEP 3: SELECT REQUIRED COLUMNS
# =====================================

orders = orders[
    [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp"
    ]
]

customers = customers[
    [
        "customer_id",
        "customer_city",
        "customer_state"
    ]
]

order_items = order_items[
    [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value"
    ]
]

products = products[
    [
        "product_id",
        "product_category_name"
    ]
]

sellers = sellers[
    [
        "seller_id",
        "seller_city",
        "seller_state"
    ]
]


# =====================================
# STEP 4: JOIN ORDER ITEMS WITH ORDERS
# =====================================

integrated_df = order_items.merge(
    orders,
    on="order_id",
    how="left",
    validate="many_to_one"
)

print("Orders joined successfully!")


# =====================================
# STEP 5: JOIN CUSTOMER INFORMATION
# =====================================

integrated_df = integrated_df.merge(
    customers,
    on="customer_id",
    how="left",
    validate="many_to_one"
)

print("Customers joined successfully!")


# =====================================
# STEP 6: JOIN PRODUCT INFORMATION
# =====================================

integrated_df = integrated_df.merge(
    products,
    on="product_id",
    how="left",
    validate="many_to_one"
)

print("Products joined successfully!")


# =====================================
# STEP 7: JOIN SELLER INFORMATION
# =====================================

integrated_df = integrated_df.merge(
    sellers,
    on="seller_id",
    how="left",
    validate="many_to_one"
)

print("Sellers joined successfully!")


# =====================================
# STEP 8: CHECK FINAL DATASET
# =====================================

print("\n========== INTEGRATION REPORT ==========")

print("Original Order Items Rows:", len(order_items))

print("Final Integrated Rows:", len(integrated_df))

print("Total Columns:", len(integrated_df.columns))

print("\nFinal Columns:")

print(integrated_df.columns.tolist())

print("\nMissing Values:")

print(integrated_df.isnull().sum())


# =====================================
# STEP 9: SAVE PROCESSED DATA
# =====================================

output_file = PROCESSED_DIR / "integrated_orders.csv"

integrated_df.to_csv(output_file, index=False)

print("\nIntegrated dataset saved successfully!")

print("Output location:", output_file)
