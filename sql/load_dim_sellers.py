
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from database_connection import engine


# 1. Define source file path

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

SELLER_FILE = RAW_DIR / "olist_sellers_dataset.csv"

BATCH_SIZE = 1000


# 2. Extract seller data

def extract_sellers():

    print("Extracting seller data...")

    df = pd.read_csv(
        SELLER_FILE,
        dtype={"seller_zip_code_prefix": str}
    )

    print("Source seller records:", len(df))

    return df


# 3. Transform and validate data

def transform_sellers(df):

    print("\nTransforming seller data...")

    columns = [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    ]

    df = df[columns].copy()

    missing_ids = df["seller_id"].isna().sum()

    duplicate_ids = df["seller_id"].duplicated().sum()

    print("Missing seller IDs:", missing_ids)
    print("Duplicate seller IDs:", duplicate_ids)

    if missing_ids > 0 or duplicate_ids > 0:
        raise ValueError("Invalid seller IDs")

    df["seller_city"] = (
        df["seller_city"].str.strip()
    )

    df["seller_state"] = (
        df["seller_state"].str.strip().str.upper()
    )

    df["seller_zip_code_prefix"] = (
        df["seller_zip_code_prefix"].str.zfill(5)
    )

    print("Missing seller cities:",
          df["seller_city"].isna().sum())

    print("Missing seller states:",
          df["seller_state"].isna().sum())

    print("Transformed records:", len(df))

    return df


# 4. Load seller dimension using UPSERT

def load_sellers(df):

    print("\nLoading seller dimension...")

    upsert_query = text("""
        INSERT INTO warehouse.dim_sellers (
            seller_id,
            seller_zip_code_prefix,
            seller_city,
            seller_state
        )
        VALUES (
            :seller_id,
            :seller_zip_code_prefix,
            :seller_city,
            :seller_state
        )
        ON CONFLICT (seller_id)
        DO UPDATE SET
            seller_zip_code_prefix =
                EXCLUDED.seller_zip_code_prefix,
            seller_city = EXCLUDED.seller_city,
            seller_state = EXCLUDED.seller_state
    """)

    # Convert missing Pandas values into SQL NULL

    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records")
    )

    with engine.begin() as connection:

        before_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_sellers
            """)
        ).scalar_one()

        print("Records before loading:", before_count)

        # Execute UPSERT in batches

        for start in range(0, len(records), BATCH_SIZE):

            batch = records[start:start + BATCH_SIZE]

            connection.execute(upsert_query, batch)

            print(
                "Processed records:",
                start + len(batch),
                "/",
                len(records)
            )

        after_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_sellers
            """)
        ).scalar_one()

        print("Records after loading:", after_count)

        if after_count != len(df):
            raise ValueError("Seller row count mismatch")

    print("Seller dimension loaded successfully!")


# 5. Validate warehouse data

def validate_sellers(source_count):

    query = text("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT seller_id) AS unique_sellers,
            COUNT(DISTINCT seller_key) AS unique_keys,
            COUNT(DISTINCT seller_state) AS total_states,
            COUNT(*) - COUNT(seller_id) AS missing_ids
        FROM warehouse.dim_sellers
    """)

    with engine.connect() as connection:

        result = connection.execute(query).one()

    print("\n===== SELLER VALIDATION =====")

    print("Source records:", source_count)
    print("Warehouse records:", result[0])
    print("Unique seller IDs:", result[1])
    print("Unique surrogate keys:", result[2])
    print("Distinct seller states:", result[3])
    print("Missing seller IDs:", result[4])

    if (
        source_count == result[0]
        and result[0] == result[1]
        and result[0] == result[2]
        and result[4] == 0
    ):
        print("Validation result: PASSED")

    else:
        raise ValueError("Seller validation failed")


# 6. Execute ETL pipeline

if __name__ == "__main__":

    print("===== SELLER DIMENSION ETL =====\n")

    sellers = extract_sellers()

    transformed_sellers = transform_sellers(sellers)

    load_sellers(transformed_sellers)

    validate_sellers(len(sellers))
