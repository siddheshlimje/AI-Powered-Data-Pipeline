
from pathlib import Path

import pandas as pd
from sqlalchemy import text

from database_connection import engine


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"


def extend_date_dimension():

    print("===== DATE DIMENSION EXTENSION =====")

    # Read shipping deadline dates

    items = pd.read_csv(
        RAW_DIR / "olist_order_items_dataset.csv",
        usecols=["shipping_limit_date"]
    )

    shipping_dates = pd.to_datetime(
        items["shipping_limit_date"],
        errors="coerce"
    )

    invalid_dates = (
        items["shipping_limit_date"].notna()
        & shipping_dates.isna()
    )

    if invalid_dates.any():
        raise ValueError("Invalid shipping limit dates")

    if shipping_dates.notna().sum() == 0:
        raise ValueError("No valid shipping dates found")

    source_min = shipping_dates.min().date()
    source_max = shipping_dates.max().date()

    print("Earliest shipping date:", source_min)
    print("Latest shipping date:", source_max)

    with engine.begin() as connection:

        # Read existing calendar coverage

        existing = connection.execute(
            text("""
                SELECT
                    MIN(full_date),
                    MAX(full_date),
                    COUNT(*)
                FROM warehouse.dim_date
            """)
        ).one()

        print("\nExisting calendar start:", existing[0])
        print("Existing calendar end:", existing[1])
        print("Existing records:", existing[2])

        # Calculate expanded calendar boundaries

        earliest = min(
            existing[0] or source_min,
            source_min
        )

        latest = max(
            existing[1] or source_max,
            source_max
        )

        start_date = f"{earliest.year}-01-01"
        end_date = f"{latest.year}-12-31"

        print("\nNew calendar start:", start_date)
        print("New calendar end:", end_date)

        # Generate continuous calendar

        df = pd.DataFrame({
            "full_date": pd.date_range(
                start=start_date,
                end=end_date,
                freq="D"
            )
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

        df["full_date"] = df["full_date"].dt.date

        # Insert only missing calendar records

        query = text("""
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
            DO NOTHING
        """)

        records = df.to_dict(orient="records")

        connection.execute(query, records)

        # Validate expanded calendar

        result = connection.execute(
            text("""
                SELECT
                    MIN(full_date),
                    MAX(full_date),
                    COUNT(*)
                FROM warehouse.dim_date
            """)
        ).one()

        if result[2] != len(df):
            raise ValueError("Calendar row count mismatch")

        valid_keys = set(
            connection.execute(
                text("""
                    SELECT date_key
                    FROM warehouse.dim_date
                """)
            ).scalars()
        )

        shipping_keys = set(
            shipping_dates.dropna()
            .dt.strftime("%Y%m%d")
            .astype(int)
        )

        missing_keys = shipping_keys - valid_keys

        if missing_keys:
            raise ValueError(
                f"Unresolved shipping dates: {missing_keys}"
            )

        print("\n===== VALIDATION =====")

        print("Calendar start:", result[0])
        print("Calendar end:", result[1])
        print("Total records:", result[2])
        print("New records added:", result[2] - existing[2])
        print("Unresolved shipping dates:", len(missing_keys))

        print("Validation result: PASSED")

    print("\nDate dimension extended successfully!")


if __name__ == "__main__":

    extend_date_dimension()
