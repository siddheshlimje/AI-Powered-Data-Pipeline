
from pathlib import Path
from decimal import Decimal

import pandas as pd
from sqlalchemy import text

from database_connection import engine


# 1. Define source file and configuration

PROJECT_DIR = Path(__file__).resolve().parents[1]

SOURCE_FILE = (
    PROJECT_DIR
    / "data"
    / "curated"
    / "order_features.csv"
)

BATCH_SIZE = 5000

DATE_MAPPING = {
    "order_purchase_timestamp": "purchase_date_key",
    "order_approved_at": "approval_date_key",
    "order_delivered_carrier_date": "carrier_date_key",
    "order_delivered_customer_date": "delivery_date_key",
    "order_estimated_delivery_date":
        "estimated_delivery_date_key"
}

FACT_COLUMNS = [
    "order_id",
    "customer_key",
    "purchase_date_key",
    "approval_date_key",
    "carrier_date_key",
    "delivery_date_key",
    "estimated_delivery_date_key",
    "order_status",
    "payment_total",
    "payment_record_count",
    "payment_types",
    "delivery_days",
    "approval_hours",
    "delivery_delay_days",
    "is_late_delivery",
    "is_payment_missing"
]


# 2. Extract curated order data

def extract_orders():

    print("Extracting curated orders...")

    orders = pd.read_csv(
        SOURCE_FILE,
        dtype={"payment_total": str}
    )

    print("Source records:", len(orders))

    print("Source columns:", len(orders.columns))

    missing_ids = orders["order_id"].isna().sum()

    duplicate_ids = orders["order_id"].duplicated().sum()

    print("Missing order IDs:", missing_ids)

    print("Duplicate order IDs:", duplicate_ids)

    if missing_ids > 0 or duplicate_ids > 0:

        raise ValueError("Invalid source order IDs")

    # Use exact decimal values for financial data

    orders["payment_total"] = orders[
        "payment_total"
    ].map(
        lambda value:
            Decimal(str(value)).quantize(Decimal("0.01"))
            if pd.notna(value)
            else None
    )

    return orders


# 3. Extract dimension lookup tables

def extract_dimensions():

    print("\nExtracting dimension lookup tables...")

    with engine.connect() as connection:

        customers = pd.read_sql(
            text("""
                SELECT
                    customer_id,
                    customer_key
                FROM warehouse.dim_customers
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

    print("Customer lookup records:", len(customers))

    print("Date lookup records:", len(dates))

    return customers, dates


# 4. Transform orders into fact records

def transform_orders(orders, customers, dates):

    print("\nTransforming order fact records...")

    # Resolve customer surrogate keys

    df = orders.merge(
        customers,
        on="customer_id",
        how="left",
        validate="many_to_one"
    )

    if len(df) != len(orders):

        raise ValueError("Customer join changed row count")

    missing_customer_keys = df[
        "customer_key"
    ].isna().sum()

    print(
        "Missing customer keys:",
        missing_customer_keys
    )

    if missing_customer_keys > 0:

        raise ValueError("Unresolved customer keys")

    df["customer_key"] = df[
        "customer_key"
    ].astype("int64")

    # Generate deterministic date keys

    valid_date_keys = set(dates["date_key"])

    for source_column, target_column in DATE_MAPPING.items():

        parsed_dates = pd.to_datetime(
            df[source_column],
            errors="coerce"
        )

        invalid_dates = (
            df[source_column].notna()
            & parsed_dates.isna()
        ).sum()

        if invalid_dates > 0:

            raise ValueError(
                f"Invalid dates in {source_column}"
            )

        df[target_column] = (
            parsed_dates
            .dt.strftime("%Y%m%d")
            .astype("Int64")
        )

        # Validate non-null keys against dim_date

        invalid_keys = (
            df[target_column].notna()
            & ~df[target_column].isin(valid_date_keys)
        ).sum()

        print(
            target_column,
            "| Missing:",
            df[target_column].isna().sum(),
            "| Invalid:",
            invalid_keys
        )

        if invalid_keys > 0:

            raise ValueError(
                f"Unresolved date keys: {target_column}"
            )

    # Purchase date is mandatory

    if df["purchase_date_key"].isna().any():

        raise ValueError("Missing purchase date keys")

    # Preserve nullable integer measures

    integer_columns = [
        "payment_record_count",
        "delivery_delay_days",
        "is_late_delivery",
        "is_payment_missing"
    ]

    for column in integer_columns:

        df[column] = df[column].astype("Int64")

    # Select destination columns

    df = df[FACT_COLUMNS].copy()

    print("Transformed fact records:", len(df))

    print("Fact columns:", len(df.columns))

    return df


# 5. Calculate reconciliation metrics

def calculate_source_metrics(df):

    payment_total = sum(
        df["payment_total"].dropna(),
        Decimal("0.00")
    )

    metrics = {
        "row_count": len(df),

        "payment_total": payment_total,

        "missing_payments": int(
            df["payment_total"].isna().sum()
        ),

        "late_deliveries": int(
            (df["is_late_delivery"] == 1).sum()
        ),

        "on_time_deliveries": int(
            (df["is_late_delivery"] == 0).sum()
        ),

        "unknown_deliveries": int(
            df["is_late_delivery"].isna().sum()
        )
    }

    print("\n===== SOURCE METRICS =====")

    for key, value in metrics.items():

        print(key, ":", value)

    return metrics


# 6. Validate warehouse metrics

def validate_warehouse(connection, source_metrics):

    query = text("""
        SELECT

            COUNT(*) AS row_count,

            COUNT(DISTINCT order_id) AS unique_orders,

            COALESCE(
                SUM(payment_total), 0
            ) AS payment_total,

            COUNT(*) FILTER (
                WHERE payment_total IS NULL
            ) AS missing_payments,

            COUNT(*) FILTER (
                WHERE is_late_delivery = 1
            ) AS late_deliveries,

            COUNT(*) FILTER (
                WHERE is_late_delivery = 0
            ) AS on_time_deliveries,

            COUNT(*) FILTER (
                WHERE is_late_delivery IS NULL
            ) AS unknown_deliveries

        FROM warehouse.fact_orders
    """)

    result = connection.execute(query).mappings().one()

    print("\n===== WAREHOUSE VALIDATION =====")

    for key, expected_value in source_metrics.items():

        actual_value = result[key]

        print(
            key,
            "| Source:", expected_value,
            "| Warehouse:", actual_value
        )

        if actual_value != expected_value:

            raise ValueError(
                f"Reconciliation failed: {key}"
            )

    if result["unique_orders"] != source_metrics["row_count"]:

        raise ValueError("Duplicate order IDs detected")

    print("Validation result: PASSED")


# 7. Load fact orders using UPSERT

def load_fact_orders(df, source_metrics):

    print("\nLoading fact_orders...")

    columns = ", ".join(FACT_COLUMNS)

    parameters = ", ".join(
        f":{column}"
        for column in FACT_COLUMNS
    )

    updates = ", ".join(
        f"{column} = EXCLUDED.{column}"
        for column in FACT_COLUMNS
        if column != "order_id"
    )

    upsert_query = text(f"""
        INSERT INTO warehouse.fact_orders (
            {columns}
        )
        VALUES (
            {parameters}
        )
        ON CONFLICT (order_id)
        DO UPDATE SET
            {updates}
    """)

    # Convert Pandas missing values to SQL NULL

    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records")
    )

    with engine.begin() as connection:

        before_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.fact_orders
            """)
        ).scalar_one()

        print("Records before loading:", before_count)

        for start in range(0, len(records), BATCH_SIZE):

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

        # Reconcile before committing transaction

        validate_warehouse(
            connection,
            source_metrics
        )

        after_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.fact_orders
            """)
        ).scalar_one()

        print("Records after loading:", after_count)

    print("Fact orders loaded successfully!")


# 8. Execute complete ETL pipeline

if __name__ == "__main__":

    print("===== FACT ORDERS ETL =====\n")

    orders = extract_orders()

    source_metrics = calculate_source_metrics(
        orders
    )

    customers, dates = extract_dimensions()

    transformed_orders = transform_orders(
        orders,
        customers,
        dates
    )

    load_fact_orders(
        transformed_orders,
        source_metrics
    )
