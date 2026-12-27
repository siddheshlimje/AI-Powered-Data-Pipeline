
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from database_connection import engine


# 1. Define source file path

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

CUSTOMER_FILE = RAW_DIR / "olist_customers_dataset.csv"


# 2. Extract customer data

def extract_customers():

    print("Extracting customer data...")

    df = pd.read_csv(
        CUSTOMER_FILE,
        dtype={"customer_zip_code_prefix": str}
    )

    print("Source records:", len(df))

    return df


# 3. Transform and validate data

def transform_customers(df):

    print("\nTransforming customer data...")

    columns = [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ]

    df = df[columns].copy()

    missing_ids = df["customer_id"].isna().sum()

    duplicate_ids = df["customer_id"].duplicated().sum()

    print("Missing customer IDs:", missing_ids)
    print("Duplicate customer IDs:", duplicate_ids)

    if missing_ids > 0 or duplicate_ids > 0:

        raise ValueError("Customer data validation failed")

    df["customer_city"] = (
        df["customer_city"].str.strip()
    )

    df["customer_state"] = (
        df["customer_state"].str.strip().str.upper()
    )

    df["customer_zip_code_prefix"] = (
        df["customer_zip_code_prefix"].str.zfill(5)
    )

    print("Transformed records:", len(df))

    return df


# 4. Load data into PostgreSQL

def load_customers(df):

    print("\nLoading customer dimension...")

    with engine.begin() as connection:

        existing_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_customers
            """)
        ).scalar_one()

        if existing_count > 0:

            raise ValueError(
                "Customer dimension already contains data. "
                "Stopping to prevent duplicate loading."
            )

        df.to_sql(
            name="dim_customers",
            con=connection,
            schema="warehouse",
            if_exists="append",
            index=False,
            chunksize=5000,
            method="multi"
        )

        target_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_customers
            """)
        ).scalar_one()

        if target_count != len(df):

            raise ValueError("Row count validation failed")

    print("Customer dimension loaded successfully!")


# 5. Validate warehouse data

def validate_customers(source_count):

    query = text("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT customer_id) AS unique_customers,
            COUNT(DISTINCT customer_key) AS unique_keys,
            COUNT(*) - COUNT(customer_id) AS missing_ids
        FROM warehouse.dim_customers
    """)

    with engine.connect() as connection:

        result = connection.execute(query).one()

    print("\n===== CUSTOMER VALIDATION =====")

    print("Source records:", source_count)
    print("Warehouse records:", result[0])
    print("Unique customer IDs:", result[1])
    print("Unique surrogate keys:", result[2])
    print("Missing customer IDs:", result[3])

    if (
        source_count == result[0]
        and result[0] == result[1]
        and result[0] == result[2]
        and result[3] == 0
    ):

        print("Validation result: PASSED")

    else:

        raise ValueError("Warehouse validation failed")


# 6. Execute ETL pipeline

if __name__ == "__main__":

    print("===== CUSTOMER DIMENSION ETL =====\n")

    customers = extract_customers()

    transformed_customers = transform_customers(customers)

    load_customers(transformed_customers)

    validate_customers(len(customers))
