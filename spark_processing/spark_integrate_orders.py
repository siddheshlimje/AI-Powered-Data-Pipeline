from decimal import Decimal
from time import perf_counter

from pyspark.sql import functions as F

from spark_utils import (
    create_spark_session,
    read_csv,
    PROCESSED_DIR
)

from spark_schemas import (
    ORDERS_SCHEMA,
    CUSTOMERS_SCHEMA,
    ORDER_ITEMS_SCHEMA,
    PRODUCTS_SCHEMA,
    SELLERS_SCHEMA
)

from spark_data_cleaning import (
    validate_primary_key,
    validate_financial_values,
    clean_customers,
    clean_products,
    clean_sellers
)


def validate_relationship(
    left_df,
    right_df,
    key,
    relationship_name
):

    invalid_count = (
        left_df.join(
            right_df.select(key),
            on=key,
            how="left_anti"
        )
        .count()
    )

    print(
        relationship_name,
        "| Invalid records:",
        invalid_count
    )

    if invalid_count > 0:

        raise ValueError(
            f"Invalid relationship: "
            f"{relationship_name}"
        )


def calculate_metrics(df):

    return df.agg(

        F.count("*").alias("row_count"),

        F.sum("price").alias("total_price"),

        F.sum("freight_value").alias("total_freight")

    ).first()


def main():

    start_time = perf_counter()

    spark = create_spark_session(
        "Olist Spark Integration Pipeline"
    )

    integrated = None

    try:

        print("===== SPARK INTEGRATION PIPELINE =====")

        # 1. Extract source data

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

        # 2. Validate source primary keys

        validate_primary_key(
            orders, ["order_id"], "Orders"
        )

        validate_primary_key(
            customers, ["customer_id"], "Customers"
        )

        validate_primary_key(
            products, ["product_id"], "Products"
        )

        validate_primary_key(
            sellers, ["seller_id"], "Sellers"
        )

        validate_primary_key(
            items,
            ["order_id", "order_item_id"],
            "Order Items"
        )

        validate_financial_values(items)

        # 3. Clean source data

        customers = clean_customers(customers)

        products = clean_products(products)

        sellers = clean_sellers(sellers)

        # 4. Validate foreign keys

        validate_relationship(
            orders,
            customers,
            "customer_id",
            "Orders -> Customers"
        )

        validate_relationship(
            items,
            orders,
            "order_id",
            "Items -> Orders"
        )

        validate_relationship(
            items,
            products,
            "product_id",
            "Items -> Products"
        )

        validate_relationship(
            items,
            sellers,
            "seller_id",
            "Items -> Sellers"
        )

        # 5. Calculate source metrics

        source_metrics = calculate_metrics(items)

        print(
            "\nOriginal item records:",
            source_metrics["row_count"]
        )

        # 6. Select required columns

        orders = orders.select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        )

        customers = customers.select(
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state"
        )

        products = products.select(
            "product_id",
            "product_category_name"
        )

        sellers = sellers.select(
            "seller_id",
            "seller_city",
            "seller_state"
        )

        # 7. Integrate datasets

        integrated = (

            items

            .join(
                orders,
                on="order_id",
                how="left"
            )

            .join(
                customers,
                on="customer_id",
                how="left"
            )

            .join(
                products,
                on="product_id",
                how="left"
            )

            .join(
                F.broadcast(sellers),
                on="seller_id",
                how="left"
            )
        )

        # 8. Feature engineering

        integrated = (

            integrated

            .withColumn(
                "item_total",
                F.col("price") +
                F.col("freight_value")
            )

            .withColumn(
                "purchase_year",
                F.year(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "purchase_month",
                F.month(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "delivery_delay_days",
                F.datediff(
                    "order_delivered_customer_date",
                    "order_estimated_delivery_date"
                )
            )

            .withColumn(
                "is_late_delivery",

                F.when(

                    (
                        F.col("order_status")
                        == "delivered"
                    ) &

                    F.col(
                        "delivery_delay_days"
                    ).isNotNull(),

                    F.when(
                        F.col("delivery_delay_days") > 0,
                        1
                    ).otherwise(0)

                ).otherwise(
                    F.lit(None).cast("integer")
                )
            )
        )

        # 9. Cache integrated dataset

        integrated = integrated.cache()

        # 10. Validate integrated dataset

        target_metrics = calculate_metrics(
            integrated
        )

        print(
            "Integrated item records:",
            target_metrics["row_count"]
        )

        for metric in [
            "row_count",
            "total_price",
            "total_freight"
        ]:

            if (
                source_metrics[metric]
                != target_metrics[metric]
            ):

                raise ValueError(
                    f"Reconciliation failed: {metric}"
                )

        validate_primary_key(
            integrated,
            ["order_id", "order_item_id"],
            "Integrated Order Items"
        )

        print(
            "Total product value:",
            target_metrics["total_price"]
        )

        print(
            "Total freight value:",
            target_metrics["total_freight"]
        )

        total_value = integrated.agg(

            F.sum("item_total").alias("total")

        ).first()["total"]

        expected_total = (

            source_metrics["total_price"] +

            source_metrics["total_freight"]
        )

        if total_value != expected_total:

            raise ValueError(
                "Item total reconciliation failed"
            )

        print("Total item value:", total_value)

        # 11. Display sample data

        integrated.select(

            "order_id",
            "order_item_id",
            "customer_city",
            "product_category_name",
            "seller_city",
            "price",
            "freight_value",
            "item_total"

        ).show(5, truncate=False)

        print("\nIntegrated schema:")

        integrated.printSchema()

        # 12. Display execution plan

        print("\nSPARK EXECUTION PLAN:")

        integrated.explain(mode="formatted")

        # 13. Write Parquet output

        PROCESSED_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        output_path = (
            PROCESSED_DIR /
            "integrated_orders"
        )

        (
            integrated.write
            .mode("overwrite")
            .parquet(output_path.as_posix())
        )

        print("\nOutput location:", output_path)

        # 14. Read output and validate

        saved_data = spark.read.parquet(
            output_path.as_posix()
        )

        saved_metrics = calculate_metrics(
            saved_data
        )

        for metric in [
            "row_count",
            "total_price",
            "total_freight"
        ]:

            if (
                saved_metrics[metric]
                != source_metrics[metric]
            ):

                raise ValueError(
                    f"Parquet validation failed: "
                    f"{metric}"
                )

        print("Parquet validation: PASSED")

        elapsed_time = (
            perf_counter() - start_time
        )

        print(
            "Execution time:",
            round(elapsed_time, 2),
            "seconds"
        )

        print("\nSPARK INTEGRATION PASSED")

    finally:

        if integrated is not None:

            integrated.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()