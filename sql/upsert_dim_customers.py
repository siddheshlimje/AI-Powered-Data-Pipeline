from pathlib import Path

import pandas as pd

from upsert_dimension import upsert_dimension


PROJECT_DIR = Path(__file__).resolve().parents[1]

SOURCE_FILE = (
    PROJECT_DIR
    / "data"
    / "raw"
    / "olist"
    / "olist_customers_dataset.csv"
)


def load_customers():

    print("===== CUSTOMER DIMENSION ETL =====")

    customers = pd.read_csv(
        SOURCE_FILE,
        dtype={"customer_zip_code_prefix": str}
    )

    customers = customers[[
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ]].copy()

    customers["customer_city"] = (
        customers["customer_city"].str.strip()
    )

    customers["customer_state"] = (
        customers["customer_state"].str.upper()
    )

    customers["customer_zip_code_prefix"] = (
        customers["customer_zip_code_prefix"]
        .str.zfill(5)
    )

    upsert_dimension(
        customers,
        "dim_customers",
        "customer_id"
    )


if __name__ == "__main__":

    load_customers()