from pathlib import Path


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

REQUIRED_FILES = [
    "olist_orders_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv"
]


def validate_source_files():

    print("===== SOURCE FILE VALIDATION =====")

    for filename in REQUIRED_FILES:

        file_path = RAW_DIR / filename

        if not file_path.is_file():
            raise FileNotFoundError(
                f"Missing file: {filename}"
            )

        if file_path.stat().st_size == 0:
            raise ValueError(
                f"Empty file: {filename}"
            )

        print(f"{filename}: PASSED")

    print("Required files:", len(REQUIRED_FILES))
    print("Source validation: PASSED")


if __name__ == "__main__":
    validate_source_files()