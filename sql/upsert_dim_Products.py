from pathlib import Path

import pandas as pd

from upsert_dimension import upsert_dimension


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"


def load_products():

    print("===== PRODUCT DIMENSION ETL =====")

    products = pd.read_csv(
        RAW_DIR / "olist_products_dataset.csv"
    )

    translations = pd.read_csv(
        RAW_DIR
        / "product_category_name_translation.csv"
    )

    products = products.merge(
        translations,
        on="product_category_name",
        how="left",
        validate="many_to_one"
    )

    products = products[[
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]].copy()

    upsert_dimension(
        products,
        "dim_products",
        "product_id"
    )


if __name__ == "__main__":

    load_products()