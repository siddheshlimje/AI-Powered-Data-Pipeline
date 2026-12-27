from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ============================================================
# 1. DEFINE PROJECT PATHS
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

PROCESSED_DIR = (
    PROJECT_DIR / "data" / "processed" / "spark"
)

CURATED_DIR = (
    PROJECT_DIR / "data" / "curated" / "spark"
)

CURATED_DIR.mkdir(parents=True, exist_ok=True)


# ============================================================
# 2. INITIALIZE SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("Olist Window Analytics")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ============================================================
# 3. READ INTEGRATED PARQUET DATASET
# ============================================================

try:

    print("\n===== SPARK WINDOW ANALYTICS =====")

    print("\nReading integrated orders...")

    input_path = PROCESSED_DIR / "integrated_orders"

    if not input_path.exists():
        raise FileNotFoundError(
            f"Integrated orders dataset not found: {input_path}"
        )

    df = spark.read.parquet(
        input_path.as_posix()
    )

    df.cache()

    total_records = df.count()

    print("Total records:", total_records)

    if total_records == 0:
        raise ValueError("Integrated dataset is empty")

    print("\nDataset schema:")

    df.printSchema()

    print("\nSample records:")

    df.show(5, truncate=False)


    # ========================================================
    # 4. VALIDATE REQUIRED COLUMNS
    # ========================================================

    required_columns = [
        "seller_id",
        "order_id",
        "price"
    ]

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    print("\nRequired columns validation passed!")

    invalid_records = df.filter(
        F.col("seller_id").isNull()
        | F.col("order_id").isNull()
        | F.col("price").cast("decimal(18,2)").isNull()
    ).count()

    print("Invalid source records:", invalid_records)

    if invalid_records > 0:
        raise ValueError("Invalid seller, order or price values")


    # ========================================================
    # 5. CALCULATE SELLER-LEVEL ORDER SALES
    # ========================================================

    print("\nCalculating seller order sales...")

    seller_orders = (
        df.groupBy(
            "seller_id",
            "order_id"
        )
        .agg(
            F.sum(
                F.col("price").cast("decimal(18,2)")
            ).alias("order_sales"),

            F.count("*").alias("total_items")
        )
    )

    seller_orders.cache()

    source_count = seller_orders.count()

    print("Seller-order records:", source_count)

    seller_orders.show(10, truncate=False)


    # ========================================================
    # 6. DEFINE WINDOW SPECIFICATIONS
    # ========================================================

    seller_window = (
        Window
        .partitionBy("seller_id")
        .orderBy(
            F.col("order_sales").desc(),
            F.col("order_id").asc()
        )
    )

    sales_window = (
        Window
        .partitionBy("seller_id")
        .orderBy(
            F.col("order_sales").desc()
        )
    )


    # ========================================================
    # 7. IMPLEMENT ROW_NUMBER, RANK AND DENSE_RANK
    # ========================================================

    print("\nApplying window functions...")

    ranked_orders = (
        seller_orders
        .withColumn(
            "row_number",
            F.row_number().over(seller_window)
        )
        .withColumn(
            "rank",
            F.rank().over(sales_window)
        )
        .withColumn(
            "dense_rank",
            F.dense_rank().over(sales_window)
        )
    )

    ranked_orders.cache()

    print("\nRanked seller orders:")

    ranked_orders.orderBy(
        "seller_id",
        "row_number"
    ).show(20, truncate=False)


    # ========================================================
    # 8. FIND TOP THREE ORDERS FOR EACH SELLER
    # ========================================================

    print("\nFinding top three orders per seller...")

    top_orders = ranked_orders.filter(
        F.col("row_number") <= 3
    )

    top_orders.orderBy(
        "seller_id",
        "row_number"
    ).show(15, truncate=False)

    top_order_count = top_orders.count()

    print("Total top-order records:", top_order_count)


    # ========================================================
    # 9. CALCULATE SELLER STATISTICS
    # ========================================================

    print("\nCalculating seller statistics...")

    total_sellers = (
        ranked_orders
        .select("seller_id")
        .distinct()
        .count()
    )

    highest_order_sales = (
        ranked_orders
        .agg(F.max("order_sales"))
        .first()[0]
    )

    lowest_order_sales = (
        ranked_orders
        .agg(F.min("order_sales"))
        .first()[0]
    )

    total_sales = (
        ranked_orders
        .agg(F.sum("order_sales"))
        .first()[0]
    )

    print("Total sellers:", total_sellers)
    print("Highest seller-order sales:", highest_order_sales)
    print("Lowest seller-order sales:", lowest_order_sales)
    print("Total merchandise sales:", total_sales)


    # ========================================================
    # 10. ANALYZE SPARK EXECUTION PLAN
    # ========================================================

    print("\n===== SPARK EXECUTION PLAN =====")

    ranked_orders.explain(mode="formatted")


    # ========================================================
    # 11. SAVE RANKED SELLER ORDERS
    # ========================================================

    print("\nSaving ranked seller orders...")

    output_path = CURATED_DIR / "ranked_seller_orders"

    (
        ranked_orders.write
        .mode("overwrite")
        .parquet(output_path.as_posix())
    )

    print("Ranked seller orders saved successfully!")


    # ========================================================
    # 12. SAVE TOP THREE ORDERS PER SELLER
    # ========================================================

    print("\nSaving top three orders per seller...")

    top_orders_path = CURATED_DIR / "top_seller_orders"

    (
        top_orders.write
        .mode("overwrite")
        .parquet(top_orders_path.as_posix())
    )

    print("Top seller orders saved successfully!")


    # ========================================================
    # 13. READ SAVED DATASETS
    # ========================================================

    saved_df = spark.read.parquet(
        output_path.as_posix()
    )

    saved_top_orders = spark.read.parquet(
        top_orders_path.as_posix()
    )


    # ========================================================
    # 14. VALIDATE OUTPUT DATA
    # ========================================================

    print("\n===== WINDOW VALIDATION =====")

    target_count = saved_df.count()

    saved_top_count = saved_top_orders.count()

    invalid_rank = saved_df.filter(
        F.col("row_number").isNull()
        | (F.col("row_number") < 1)
        | F.col("rank").isNull()
        | (F.col("rank") < 1)
        | F.col("dense_rank").isNull()
        | (F.col("dense_rank") < 1)
    ).count()

    duplicate_ranks = (
        saved_df
        .groupBy("seller_id", "row_number")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    duplicate_orders = (
        saved_df
        .groupBy("seller_id", "order_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    invalid_top_sellers = (
        saved_top_orders
        .groupBy("seller_id")
        .count()
        .filter(F.col("count") > 3)
        .count()
    )

    saved_sales = (
        saved_df
        .agg(F.sum("order_sales"))
        .first()[0]
    )

    source_sales = (
        df.agg(
            F.sum(
                F.col("price").cast("decimal(18,2)")
            )
        ).first()[0]
    )

    sales_difference = source_sales - saved_sales

    print("Original item records:", total_records)
    print("Source seller-order records:", source_count)
    print("Target seller-order records:", target_count)
    print("Total unique sellers:", total_sellers)
    print("Top-order records:", saved_top_count)
    print("Invalid rankings:", invalid_rank)
    print("Duplicate row numbers:", duplicate_ranks)
    print("Duplicate seller orders:", duplicate_orders)
    print("Sellers with more than 3 top orders:", invalid_top_sellers)
    print("Source merchandise sales:", source_sales)
    print("Target merchandise sales:", saved_sales)
    print("Sales difference:", sales_difference)

    if (
        source_count == target_count
        and top_order_count == saved_top_count
        and invalid_rank == 0
        and duplicate_ranks == 0
        and duplicate_orders == 0
        and invalid_top_sellers == 0
        and sales_difference == 0
    ):
        print("\n===== WINDOW VALIDATION PASSED =====")
    else:
        raise ValueError(
            "Window functions validation failed"
        )


    # ========================================================
    # 15. RELEASE CACHED DATA
    # ========================================================

    df.unpersist()

    seller_orders.unpersist()

    ranked_orders.unpersist()

    print("\nSpark window analytics completed successfully!")


# ============================================================
# 16. ERROR HANDLING
# ============================================================

except Exception as error:

    print("\n===== SPARK WINDOW ANALYTICS FAILED =====")

    print("Error:", error)

    raise


# ============================================================
# 17. STOP SPARK SESSION
# ============================================================

finally:

    spark.stop()

    print("\nSpark session stopped.")