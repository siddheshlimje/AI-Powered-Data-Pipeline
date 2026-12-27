from pathlib import Path

import pandas as pd
from sqlalchemy import text
from database_connection import engine


# 1. Define source paths

PROJECT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"


# 2. Extract data

def extract_products():

    products = pd.read_csv(
        RAW_DIR / "olist_products_dataset.csv"
    )

    translations = pd.read_csv(
        RAW_DIR / "product_category_name_translation.csv"
    )

    print("Source product records:", len(products))
    print("Translation records:", len(translations))

    return products, translations


# 3. Transform data

def transform_products(products, translations):

    print("\nTransforming product data...")

    missing_ids = products["product_id"].isna().sum()

    duplicate_ids = products["product_id"].duplicated().sum()

    print("Missing product IDs:", missing_ids)
    print("Duplicate product IDs:", duplicate_ids)

    if missing_ids > 0 or duplicate_ids > 0:
        raise ValueError("Invalid product IDs")

    # Join products with category translations

    df = products.merge(
        translations,
        on="product_category_name",
        how="left",
        validate="many_to_one"
    )

    # Validate row count

    if len(df) != len(products):
        raise ValueError("Product row count mismatch")

    # Investigate missing categories

    missing_categories = (
        df["product_category_name"].isna().sum()
    )

    missing_translations = (
        df["product_category_name"].notna()
        & df["product_category_name_english"].isna()
    ).sum()

    print("Missing original categories:", missing_categories)

    print(
        "Categories without English translation:",
        missing_translations
    )

    # Select warehouse columns

    columns = [
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    df = df[columns].copy()

    print("Transformed product records:", len(df))

    return df


# 4. Load product dimension

def load_products(df):

    print("\nLoading product dimension...")

    with engine.begin() as connection:

        existing_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_products
            """)
        ).scalar_one()

        if existing_count > 0:
            raise ValueError(
                "Product dimension already contains data"
            )

        df.to_sql(
            name="dim_products",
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
                FROM warehouse.dim_products
            """)
        ).scalar_one()

        if target_count != len(df):
            raise ValueError("Product loading count mismatch")

    print("Product dimension loaded successfully!")


# 5. Validate warehouse data

def validate_products(source_count):

    query = text("""
        SELECT
            COUNT(*) AS total_records,
            COUNT(DISTINCT product_id) AS unique_products,
            COUNT(DISTINCT product_key) AS unique_keys,
            COUNT(*) FILTER (
                WHERE product_category_name_english IS NULL
            ) AS missing_english_categories
        FROM warehouse.dim_products
    """)

    with engine.connect() as connection:
        result = connection.execute(query).one()

    print("\n===== PRODUCT VALIDATION =====")

    print("Source records:", source_count)
    print("Warehouse records:", result[0])
    print("Unique product IDs:", result[1])
    print("Unique surrogate keys:", result[2])
    print("Missing English categories:", result[3])

    if source_count == result[0] == result[1] == result[2]:
        print("Validation result: PASSED")
    else:
        raise ValueError("Product validation failed")


# 6. Execute pipeline

if __name__ == "__main__":

    print("===== PRODUCT DIMENSION ETL =====\n")

    products, translations = extract_products()

    transformed_products = transform_products(
        products,
        translations
    )

    load_products(transformed_products)

    validate_products(len(products))
