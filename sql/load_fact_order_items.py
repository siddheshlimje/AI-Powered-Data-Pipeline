
from pathlib import Path
from decimal import Decimal

import pandas as pd
from sqlalchemy import text

from database_connection import engine


# 1. Configuration

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

BATCH_SIZE = 5000

FACT_COLUMNS = [
    "order_id",
    "order_item_id",
    "customer_key",
    "product_key",
    "seller_key",
    "purchase_date_key",
    "shipping_limit_date_key",
    "order_status",
    "price",
    "freight_value"
]


# 2. Extract source data

def extract_data():

    print("Extracting source datasets...")

    items = pd.read_csv(
        RAW_DIR / "olist_order_items_dataset.csv",
        dtype={
            "price": str,
            "freight_value": str
        }
    )

    orders = pd.read_csv(
        RAW_DIR / "olist_orders_dataset.csv",
        usecols=[
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp"
        ]
    )

    print("Source item records:", len(items))

    print("Source order records:", len(orders))

    return items, orders


# 3. Validate source data

def validate_source(items, orders):

    print("\nValidating source data...")

    primary_key = [
        "order_id",
        "order_item_id"
    ]

    missing_keys = (
        items[primary_key]
        .isna()
        .any(axis=1)
        .sum()
    )

    duplicate_keys = items.duplicated(
        subset=primary_key
    ).sum()

    print("Missing composite keys:", missing_keys)

    print("Duplicate composite keys:", duplicate_keys)

    if missing_keys > 0 or duplicate_keys > 0:

        raise ValueError("Invalid item primary keys")

    if orders["order_id"].isna().any():

        raise ValueError("Missing source order IDs")

    if orders["order_id"].duplicated().any():

        raise ValueError("Duplicate source order IDs")

    for column in ["price", "freight_value"]:

        if items[column].isna().any():

            raise ValueError(
                f"Missing financial values: {column}"
            )

        items[column] = items[column].map(
            lambda value: Decimal(value).quantize(
                Decimal("0.01")
            )
        )

        if (items[column] < 0).any():

            raise ValueError(
                f"Negative financial values: {column}"
            )

    print("Source validation: PASSED")


# 4. Extract dimension lookup tables

def extract_dimensions():

    print("\nExtracting dimension tables...")

    with engine.connect() as connection:

        customers = pd.read_sql(
            text("""
                SELECT customer_id, customer_key
                FROM warehouse.dim_customers
            """),
            connection
        )

        products = pd.read_sql(
            text("""
                SELECT product_id, product_key
                FROM warehouse.dim_products
            """),
            connection
        )

        sellers = pd.read_sql(
            text("""
                SELECT seller_id, seller_key
                FROM warehouse.dim_sellers
            """),
            connection
        )

        dates = pd.read_sql(
            text("""
                SELECT date_key
                FROM warehouse.dim_date
            """),
            connection
        )

    print("Customer records:", len(customers))

    print("Product records:", len(products))

    print("Seller records:", len(sellers))

    print("Date records:", len(dates))

    return customers, products, sellers, dates


# 5. Reusable dimension lookup function

def resolve_dimension(
    df,
    dimension,
    natural_key,
    surrogate_key
):

    original_count = len(df)

    df = df.merge(
        dimension,
        on=natural_key,
        how="left",
        validate="many_to_one"
    )

    if len(df) != original_count:

        raise ValueError(
            f"Row multiplication: {natural_key}"
        )

    missing_keys = df[surrogate_key].isna().sum()

    print(
        f"Missing {surrogate_key}:",
        missing_keys
    )

    if missing_keys > 0:

        raise ValueError(
            f"Unresolved dimension: {surrogate_key}"
        )

    df[surrogate_key] = df[
        surrogate_key
    ].astype("int64")

    return df


# 6. Transform source records

def transform_items(
    items,
    orders,
    customers,
    products,
    sellers,
    dates
):

    print("\nTransforming order items...")

    df = items.merge(
        orders,
        on="order_id",
        how="left",
        validate="many_to_one",
        indicator=True
    )

    unmatched_orders = (
        df["_merge"] != "both"
    ).sum()

    print("Unmatched orders:", unmatched_orders)

    if unmatched_orders > 0:

        raise ValueError("Unresolved order IDs")

    df = df.drop(columns="_merge")

    # Resolve customer key

    df = resolve_dimension(
        df,
        customers,
        "customer_id",
        "customer_key"
    )

    # Resolve product key

    df = resolve_dimension(
        df,
        products,
        "product_id",
        "product_key"
    )

    # Resolve seller key

    df = resolve_dimension(
        df,
        sellers,
        "seller_id",
        "seller_key"
    )

    # Generate date keys

    date_mapping = {
        "order_purchase_timestamp":
            "purchase_date_key",

        "shipping_limit_date":
            "shipping_limit_date_key"
    }

    valid_date_keys = set(dates["date_key"])

    for source, target in date_mapping.items():

        parsed_dates = pd.to_datetime(
            df[source],
            errors="coerce"
        )

        invalid_dates = (
            df[source].notna()
            & parsed_dates.isna()
        ).sum()

        if invalid_dates > 0:

            raise ValueError(
                f"Invalid source dates: {source}"
            )

        df[target] = (
            parsed_dates
            .dt.strftime("%Y%m%d")
            .astype("Int64")
        )

        invalid_keys = (
            df[target].notna()
            & ~df[target].isin(valid_date_keys)
        )

        print(
            target,
            "| Missing:", df[target].isna().sum(),
            "| Invalid:", invalid_keys.sum()
        )

        if invalid_keys.any():

            print(
                "Unresolved dates:",
                df.loc[invalid_keys, source]
                .drop_duplicates()
                .head(10)
                .tolist()
            )

            raise ValueError(
                f"Unresolved date keys: {target}"
            )

    if df["purchase_date_key"].isna().any():

        raise ValueError("Missing purchase dates")

    df["order_item_id"] = df[
        "order_item_id"
    ].astype("int64")

    df = df[FACT_COLUMNS].copy()

    if len(df) != len(items):

        raise ValueError("Final row count mismatch")

    print("Transformed records:", len(df))

    return df


# 7. Calculate source financial metrics

def calculate_source_metrics(items):

    total_price = sum(
        items["price"],
        Decimal("0.00")
    )

    total_freight = sum(
        items["freight_value"],
        Decimal("0.00")
    )

    metrics = {
        "row_count": len(items),

        "total_price": total_price,

        "total_freight": total_freight,

        "total_item_value":
            total_price + total_freight
    }

    print("\n===== SOURCE METRICS =====")

    for key, value in metrics.items():

        print(key, ":", value)

    return metrics


# 8. Reconcile warehouse metrics

def validate_warehouse(
    connection,
    source_metrics
):

    query = text("""
        SELECT
            COUNT(*) AS row_count,

            COUNT(
                DISTINCT (order_id, order_item_id)
            ) AS unique_items,

            COALESCE(SUM(price), 0)
                AS total_price,

            COALESCE(SUM(freight_value), 0)
                AS total_freight,

            COALESCE(SUM(item_total), 0)
                AS total_item_value

        FROM warehouse.fact_order_items
    """)

    result = connection.execute(
        query
    ).mappings().one()

    print("\n===== WAREHOUSE VALIDATION =====")

    for key, expected in source_metrics.items():

        actual = result[key]

        print(
            key,
            "| Source:", expected,
            "| Warehouse:", actual
        )

        if actual != expected:

            raise ValueError(
                f"Reconciliation failed: {key}"
            )

    if result["unique_items"] != source_metrics["row_count"]:

        raise ValueError("Duplicate order items")

    print("Validation result: PASSED")


# 9. Load data using composite key UPSERT

def load_items(df, source_metrics):

    print("\nLoading fact_order_items...")

    columns = ", ".join(FACT_COLUMNS)

    parameters = ", ".join(
        f":{column}"
        for column in FACT_COLUMNS
    )

    updates = ", ".join(
        f"{column} = EXCLUDED.{column}"
        for column in FACT_COLUMNS
        if column not in [
            "order_id",
            "order_item_id"
        ]
    )

    upsert_query = text(f"""
        INSERT INTO warehouse.fact_order_items (
            {columns}
        )
        VALUES (
            {parameters}
        )
        ON CONFLICT (
            order_id,
            order_item_id
        )
        DO UPDATE SET
            {updates}
    """)

    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records")
    )

    with engine.begin() as connection:

        before_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.fact_order_items
            """)
        ).scalar_one()

        print("Records before loading:", before_count)

        for start in range(
            0,
            len(records),
            BATCH_SIZE
        ):

            batch = records[
                start:start + BATCH_SIZE
            ]

            connection.execute(
                upsert_query,
                batch
            )

            print(
                "Processed:",
                start + len(batch),
                "/",
                len(records)
            )

        validate_warehouse(
            connection,
            source_metrics
        )

        after_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.fact_order_items
            """)
        ).scalar_one()

        print("Records after loading:", after_count)

    print("Fact order items loaded successfully!")


# 10. Main execution

if __name__ == "__main__":

    print("===== FACT ORDER ITEMS ETL =====\n")

    items, orders = extract_data()

    validate_source(items, orders)

    source_metrics = calculate_source_metrics(items)

    customers, products, sellers, dates = (
        extract_dimensions()
    )

    transformed_items = transform_items(
        items,
        orders,
        customers,
        products,
        sellers,
        dates
    )

    load_items(
        transformed_items,
        source_metrics
    )
