from pyspark.sql import functions as F

from spark_utils import (
    create_spark_session,
    read_csv
)

from spark_schemas import (
    ORDERS_SCHEMA,
    CUSTOMERS_SCHEMA,
    ORDER_ITEMS_SCHEMA,
    PRODUCTS_SCHEMA,
    SELLERS_SCHEMA
)


def profile_missing_values(df, dataset_name):

    print(f"\n===== {dataset_name} NULL PROFILE =====")

    expressions = [

        F.count(
            F.when(
                F.col(column).isNull(),
                1
            )
        ).alias(column)

        for column in df.columns
    ]

    df.select(*expressions).show(
        truncate=False,
        vertical=True
    )


def validate_primary_key(df, keys, dataset_name):

    null_condition = F.lit(False)

    for key in keys:

        null_condition = (
            null_condition |
            F.col(key).isNull()
        )

    missing_keys = (
        df.filter(null_condition)
        .count()
    )

    duplicate_keys = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    print(f"\nDataset: {dataset_name}")
    print("Missing keys:", missing_keys)
    print("Duplicate key groups:", duplicate_keys)

    if missing_keys > 0 or duplicate_keys > 0:

        raise ValueError(
            f"Primary key validation failed: "
            f"{dataset_name}"
        )

    print("Primary key validation: PASSED")


def clean_customers(customers):

    return (
        customers
        .withColumn(
            "customer_city",
            F.lower(F.trim(F.col("customer_city")))
        )
        .withColumn(
            "customer_state",
            F.upper(F.trim(F.col("customer_state")))
        )
        .withColumn(
            "customer_zip_code_prefix",
            F.lpad(
                F.col("customer_zip_code_prefix"),
                5,
                "0"
            )
        )
    )


def clean_products(products):

    return products.withColumn(

        "product_category_name",

        F.coalesce(
            F.col("product_category_name"),
            F.lit("unknown")
        )
    )


def clean_sellers(sellers):

    return (
        sellers
        .withColumn(
            "seller_city",
            F.lower(F.trim(F.col("seller_city")))
        )
        .withColumn(
            "seller_state",
            F.upper(F.trim(F.col("seller_state")))
        )
    )


def validate_financial_values(items):

    invalid_records = (
        items.filter(

            F.col("price").isNull() |

            F.col("freight_value").isNull() |

            (F.col("price") < 0) |

            (F.col("freight_value") < 0)

        ).count()
    )

    print(
        "Invalid financial records:",
        invalid_records
    )

    if invalid_records > 0:

        raise ValueError(
            "Invalid financial values detected"
        )


def main():

    spark = create_spark_session(
        "Olist Spark Data Cleaning"
    )

    try:

        orders = read_csv(
            spark,
            "olist_orders_dataset.csv",
            ORDERS_SCHEMA
        )

        customers = read_csv(
            spark,
            "olist_customers_dataset.csv",
            CUSTOMERS_SCHEMA
        )

        items = read_csv(
            spark,
            "olist_order_items_dataset.csv",
            ORDER_ITEMS_SCHEMA
        )

        products = read_csv(
            spark,
            "olist_products_dataset.csv",
            PRODUCTS_SCHEMA
        )

        sellers = read_csv(
            spark,
            "olist_sellers_dataset.csv",
            SELLERS_SCHEMA
        )

        datasets = [

            (orders, ["order_id"], "Orders"),

            (
                customers,
                ["customer_id"],
                "Customers"
            ),

            (
                items,
                ["order_id", "order_item_id"],
                "Order Items"
            ),

            (
                products,
                ["product_id"],
                "Products"
            ),

            (
                sellers,
                ["seller_id"],
                "Sellers"
            )
        ]

        for df, keys, name in datasets:

            profile_missing_values(df, name)

            validate_primary_key(df, keys, name)

        validate_financial_values(items)

        customers = clean_customers(customers)

        products = clean_products(products)

        sellers = clean_sellers(sellers)

        print("\nCleaned customers:")

        customers.show(5, truncate=False)

        print("\nCleaned products:")

        products.select(
            "product_id",
            "product_category_name"
        ).show(5, truncate=False)

        print("\nCleaned sellers:")

        sellers.show(5, truncate=False)

        print("\nSPARK DATA CLEANING PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()