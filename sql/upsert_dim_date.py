from pathlib import Path

import pandas as pd

from sqlalchemy import text
from database_connection import engine

from load_dim_date import generate_date_dimension

from upsert_dimension import upsert_dimension


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

DATE_COLUMNS = [
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date"
]


def load_dates():

    orders = pd.read_csv(
        RAW_DIR / "olist_orders_dataset.csv",
        usecols=DATE_COLUMNS
    )

    items = pd.read_csv(
        RAW_DIR / "olist_order_items_dataset.csv",
        usecols=["shipping_limit_date"]
    )

    all_dates = pd.concat(
        [orders[column] for column in DATE_COLUMNS]
        + [items["shipping_limit_date"]],
        ignore_index=True
    )

    parsed_dates = pd.to_datetime(
        all_dates,
        errors="coerce"
    )

    invalid_dates = (
        all_dates.notna() & parsed_dates.isna()
    )

    if invalid_dates.any():
        raise ValueError("Invalid source timestamps")

    if parsed_dates.notna().sum() == 0:
        raise ValueError("No valid source dates")

    earliest = parsed_dates.min()
    latest = parsed_dates.max()

    # Preserve existing calendar coverage

    with engine.connect() as connection:

        existing = connection.execute(
            text("""
                SELECT MIN(full_date), MAX(full_date)
                FROM warehouse.dim_date
            """)
        ).one()

    if existing[0] is not None:

        earliest = min(
            earliest,
            pd.Timestamp(existing[0])
        )

        latest = max(
            latest,
            pd.Timestamp(existing[1])
        )

    start_date = pd.Timestamp(
        year=earliest.year,
        month=1,
        day=1
    )

    end_date = pd.Timestamp(
        year=latest.year,
        month=12,
        day=31
    )

    dates = generate_date_dimension(
        start_date,
        end_date
    )

    print("Calendar start:", start_date.date())
    print("Calendar end:", end_date.date())
    print("Calendar records:", len(dates))

    upsert_dimension(
        dates,
        "dim_date",
        "date_key"
    )


if __name__ == "__main__":

    load_dates()