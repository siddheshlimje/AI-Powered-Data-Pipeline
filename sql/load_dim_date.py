
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from database_connection import engine


# 1. Define source file path

PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

ORDERS_FILE = RAW_DIR / "olist_orders_dataset.csv"

BATCH_SIZE = 1000

DATE_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]


# 2. Extract order dates

def extract_date_range():

    print("Extracting order dates...")

    orders = pd.read_csv(
        ORDERS_FILE,
        usecols=DATE_COLUMNS
    )

    for column in DATE_COLUMNS:

        orders[column] = pd.to_datetime(
            orders[column],
            errors="coerce"
        )

    # Find earliest and latest valid dates

    min_date = orders[DATE_COLUMNS].min().min()

    max_date = orders[DATE_COLUMNS].max().max()

    if pd.isna(min_date) or pd.isna(max_date):
        raise ValueError("No valid source dates found")

    print("Earliest source date:", min_date)
    print("Latest source date:", max_date)

    # Extend to complete calendar years

    start_date = pd.Timestamp(
        year=min_date.year,
        month=1,
        day=1
    )

    end_date = pd.Timestamp(
        year=max_date.year,
        month=12,
        day=31
    )

    print("Calendar start date:", start_date.date())
    print("Calendar end date:", end_date.date())

    return start_date, end_date


# 3. Generate calendar dimension

def generate_date_dimension(start_date, end_date):

    print("\nGenerating date dimension...")

    dates = pd.date_range(
        start=start_date,
        end=end_date,
        freq="D"
    )

    df = pd.DataFrame({
        "full_date": dates
    })

    df["date_key"] = (
        df["full_date"]
        .dt.strftime("%Y%m%d")
        .astype(int)
    )

    df["year"] = df["full_date"].dt.year

    df["quarter"] = df["full_date"].dt.quarter

    df["month"] = df["full_date"].dt.month

    df["month_name"] = (
        df["full_date"].dt.month_name()
    )

    df["day"] = df["full_date"].dt.day

    df["day_name"] = (
        df["full_date"].dt.day_name()
    )

    df["is_weekend"] = (
        df["full_date"].dt.dayofweek >= 5
    )

    # Convert timestamps into Python date objects

    df["full_date"] = df["full_date"].dt.date

    # Select warehouse columns

    df = df[
        [
            "date_key",
            "full_date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_name",
            "is_weekend"
        ]
    ]

    print("Generated calendar records:", len(df))

    print("\nSample calendar records:")
    print(df.head())

    return df


# 4. Validate generated calendar

def validate_calendar(df, start_date, end_date):

    print("\nValidating generated calendar...")

    expected_days = (
        end_date - start_date
    ).days + 1

    duplicate_keys = df["date_key"].duplicated().sum()

    duplicate_dates = df["full_date"].duplicated().sum()

    missing_values = df.isna().sum().sum()

    print("Expected calendar days:", expected_days)
    print("Actual calendar days:", len(df))
    print("Duplicate date keys:", duplicate_keys)
    print("Duplicate dates:", duplicate_dates)
    print("Missing values:", missing_values)

    if (
        len(df) != expected_days
        or duplicate_keys > 0
        or duplicate_dates > 0
        or missing_values > 0
    ):
        raise ValueError("Calendar validation failed")

    print("Calendar validation: PASSED")


# 5. Load calendar using UPSERT

def load_dates(df):

    print("\nLoading date dimension...")

    upsert_query = text("""
        INSERT INTO warehouse.dim_date (
            date_key,
            full_date,
            year,
            quarter,
            month,
            month_name,
            day,
            day_name,
            is_weekend
        )
        VALUES (
            :date_key,
            :full_date,
            :year,
            :quarter,
            :month,
            :month_name,
            :day,
            :day_name,
            :is_weekend
        )
        ON CONFLICT (date_key)
        DO UPDATE SET
            full_date = EXCLUDED.full_date,
            year = EXCLUDED.year,
            quarter = EXCLUDED.quarter,
            month = EXCLUDED.month,
            month_name = EXCLUDED.month_name,
            day = EXCLUDED.day,
            day_name = EXCLUDED.day_name,
            is_weekend = EXCLUDED.is_weekend
    """)

    records = df.to_dict(orient="records")

    with engine.begin() as connection:

        before_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_date
            """)
        ).scalar_one()

        print("Records before loading:", before_count)

        for start in range(0, len(records), BATCH_SIZE):

            batch = records[start:start + BATCH_SIZE]

            connection.execute(upsert_query, batch)

            print(
                "Processed records:",
                start + len(batch),
                "/",
                len(records)
            )

        # Validate coverage of the generated range

        loaded_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_date
                WHERE full_date BETWEEN
                    :start_date AND :end_date
            """),
            {
                "start_date": df["full_date"].min(),
                "end_date": df["full_date"].max()
            }
        ).scalar_one()

        if loaded_count != len(df):
            raise ValueError("Date loading count mismatch")

        after_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM warehouse.dim_date
            """)
        ).scalar_one()

        print("Records after loading:", after_count)

    print("Date dimension loaded successfully!")


# 6. Validate warehouse calendar

def validate_warehouse_dates():

    query = text("""
        SELECT
            COUNT(*) AS total_dates,
            COUNT(DISTINCT date_key) AS unique_keys,
            MIN(full_date) AS earliest_date,
            MAX(full_date) AS latest_date,

            COUNT(*) FILTER (
                WHERE is_weekend = TRUE
            ) AS weekend_days,

            COUNT(*) FILTER (
                WHERE is_weekend = FALSE
            ) AS weekday_days,

            MAX(full_date) - MIN(full_date) + 1
                AS expected_days

        FROM warehouse.dim_date
    """)

    with engine.connect() as connection:

        result = connection.execute(query).one()

    print("\n===== DATE DIMENSION VALIDATION =====")

    print("Warehouse records:", result[0])
    print("Unique date keys:", result[1])
    print("Earliest calendar date:", result[2])
    print("Latest calendar date:", result[3])
    print("Weekend days:", result[4])
    print("Weekday days:", result[5])
    print("Expected calendar days:", result[6])

    if (
        result[0] == result[1] == result[6]
        and result[4] + result[5] == result[0]
    ):
        print("Validation result: PASSED")

    else:
        raise ValueError("Date dimension validation failed")


# 7. Execute ETL pipeline

if __name__ == "__main__":

    print("===== DATE DIMENSION ETL =====\n")

    start_date, end_date = extract_date_range()

    date_dimension = generate_date_dimension(
        start_date,
        end_date
    )

    validate_calendar(
        date_dimension,
        start_date,
        end_date
    )

    load_dates(date_dimension)

    validate_warehouse_dates()
