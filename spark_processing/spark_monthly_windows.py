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

INPUT_PATH = PROCESSED_DIR / "integrated_orders"

OUTPUT_PATH = CURATED_DIR / "monthly_windows"


# ============================================================
# 2. INITIALIZE SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("Olist Monthly Window Analytics")
    .master("local[4]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    print("\n========================================")
    print("SPARK MONTHLY WINDOW ANALYTICS")
    print("========================================")


    # ========================================================
    # 3. READ INTEGRATED ORDERS
    # ========================================================

    print("\nReading integrated orders...")

    if not INPUT_PATH.exists():
        raise FileNotFoundError(
            f"Input dataset not found: {INPUT_PATH}"
        )

    df = spark.read.parquet(
        INPUT_PATH.as_posix()
    )

    print("\nAvailable columns:")

    print(df.columns)

    print("\nDataset schema:")

    df.printSchema()


    # ========================================================
    # 4. VALIDATE REQUIRED COLUMNS
    # ========================================================

    required_columns = [
        "order_id",
        "order_purchase_timestamp",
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


    # ========================================================
    # 5. PREPARE SOURCE DATA
    # ========================================================

    print("\nPreparing source data...")

    prepared_df = (
        df.select(
            "order_id",

            F.to_date(
                "order_purchase_timestamp"
            ).alias("purchase_date"),

            F.col("price")
            .cast("decimal(18,2)")
            .alias("price")
        )
        .withColumn(
            "sales_month",
            F.trunc("purchase_date", "month")
        )
    )

    prepared_df.cache()

    source_count = prepared_df.count()

    print("Source item records:", source_count)

    if source_count == 0:
        raise ValueError("Source dataset is empty")

    invalid_records = prepared_df.filter(
        F.col("order_id").isNull()
        | F.col("purchase_date").isNull()
        | F.col("price").isNull()
    ).count()

    print("Invalid source records:", invalid_records)

    if invalid_records > 0:
        raise ValueError(
            "Invalid source records detected"
        )

    source_sales = (
        prepared_df
        .agg(F.sum("price"))
        .first()[0]
    )

    source_orders = (
        prepared_df
        .select("order_id")
        .distinct()
        .count()
    )

    print("Source merchandise sales:", source_sales)

    print("Distinct source orders:", source_orders)

    prepared_df.show(5, truncate=False)


    # ========================================================
    # 6. CALCULATE MONTHLY SALES
    # ========================================================

    print("\nCalculating monthly sales...")

    monthly_sales = (
        prepared_df
        .groupBy("sales_month")
        .agg(
            F.sum("price").alias("total_sales"),

            F.countDistinct("order_id")
            .alias("total_orders"),

            F.count("*")
            .alias("total_items"),

            F.round(
                F.avg("price"), 2
            ).alias("average_item_price")
        )
        .orderBy("sales_month")
    )

    monthly_sales.cache()

    print("\nMonthly sales summary:")

    monthly_sales.show(50, truncate=False)


    # ========================================================
    # 7. GENERATE CONTINUOUS MONTHLY CALENDAR
    # ========================================================

    print("\nGenerating monthly calendar...")

    date_range = monthly_sales.agg(
        F.min("sales_month").alias("start_month"),
        F.max("sales_month").alias("end_month")
    )

    calendar = date_range.select(
        F.explode(
            F.sequence(
                F.col("start_month"),
                F.col("end_month"),
                F.expr("INTERVAL 1 MONTH")
            )
        ).alias("sales_month")
    )

    calendar_count = calendar.count()

    original_month_count = monthly_sales.count()

    missing_months = (
        calendar_count - original_month_count
    )

    print("Original months:", original_month_count)

    print("Calendar months:", calendar_count)

    print("Missing months:", missing_months)


    # ========================================================
    # 8. HANDLE MISSING MONTHS
    # ========================================================

    monthly_df = (
        calendar
        .join(
            monthly_sales,
            on="sales_month",
            how="left"
        )
        .withColumn(
            "is_missing_month",
            F.when(
                F.col("total_sales").isNull(),
                1
            ).otherwise(0)
        )
        .fillna(
            0,
            subset=[
                "total_sales",
                "total_orders",
                "total_items"
            ]
        )
        .orderBy("sales_month")
    )

    print("\nContinuous monthly dataset:")

    monthly_df.show(50, truncate=False)


    # ========================================================
    # 9. DEFINE WINDOW SPECIFICATIONS
    # ========================================================

    chronological_window = (
        Window.orderBy(
            F.col("sales_month").asc()
        )
    )

    cumulative_window = (
        Window
        .orderBy("sales_month")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    moving_average_window = (
        Window
        .orderBy("sales_month")
        .rowsBetween(-2, 0)
    )

    ranking_window = (
        Window.orderBy(
            F.col("total_sales").desc()
        )
    )


    # ========================================================
    # 10. IMPLEMENT LAG AND LEAD
    # ========================================================

    print("\nApplying LAG and LEAD...")

    analytics_df = (
        monthly_df

        .withColumn(
            "previous_month_sales",

            F.lag("total_sales", 1)
            .over(chronological_window)
        )

        .withColumn(
            "next_month_sales",

            F.lead("total_sales", 1)
            .over(chronological_window)
        )
    )


    # ========================================================
    # 11. CALCULATE MONTH-OVER-MONTH GROWTH
    # ========================================================

    print("\nCalculating monthly growth...")

    analytics_df = (
        analytics_df

        .withColumn(
            "sales_difference",

            F.col("total_sales")
            - F.col("previous_month_sales")
        )

        .withColumn(
            "mom_growth_pct",

            F.when(
                F.col("previous_month_sales").isNotNull()
                & (F.col("previous_month_sales") != 0),

                F.round(
                    (
                        F.col("total_sales")
                        - F.col("previous_month_sales")
                    )
                    / F.col("previous_month_sales")
                    * 100,
                    2
                )
            )
        )
    )


    # ========================================================
    # 12. CALCULATE CUMULATIVE SALES
    # ========================================================

    print("\nCalculating cumulative sales...")

    analytics_df = analytics_df.withColumn(
        "cumulative_sales",

        F.sum("total_sales")
        .over(cumulative_window)
    )


    # ========================================================
    # 13. CALCULATE THREE-MONTH MOVING AVERAGE
    # ========================================================

    print("\nCalculating moving average...")

    analytics_df = analytics_df.withColumn(
        "moving_avg_3_month",

        F.when(
            F.count("total_sales")
            .over(moving_average_window) == 3,

            F.round(
                F.avg("total_sales")
                .over(moving_average_window),
                2
            )
        )
    )


    # ========================================================
    # 14. IMPLEMENT MONTHLY SALES RANKING
    # ========================================================

    print("\nRanking monthly sales...")

    analytics_df = analytics_df.withColumn(
        "sales_rank",

        F.dense_rank().over(ranking_window)
    )


    # ========================================================
    # 15. CALCULATE AVERAGE ORDER VALUE
    # ========================================================

    analytics_df = analytics_df.withColumn(
        "average_order_value",

        F.when(
            F.col("total_orders") > 0,

            F.round(
                F.col("total_sales")
                / F.col("total_orders"),
                2
            )
        )
    )


    # ========================================================
    # 16. CLASSIFY MONTHLY PERFORMANCE
    # ========================================================

    print("\nClassifying monthly performance...")

    analytics_df = analytics_df.withColumn(
        "performance_category",

        F.when(
            F.col("is_missing_month") == 1,
            "NO SOURCE RECORDS"
        )

        .when(
            F.col("previous_month_sales").isNull(),
            "FIRST MONTH"
        )

        .when(
            F.col("previous_month_sales") == 0,
            "ZERO BASE"
        )

        .when(
            F.col("mom_growth_pct") >= 20,
            "HIGH GROWTH"
        )

        .when(
            F.col("mom_growth_pct") > 0,
            "MODERATE GROWTH"
        )

        .when(
            F.col("mom_growth_pct") == 0,
            "STABLE"
        )

        .otherwise("DECLINE")
    )


    # ========================================================
    # 17. SELECT FINAL ANALYTICAL COLUMNS
    # ========================================================

    final_df = (
        analytics_df.select(
            "sales_month",
            "total_orders",
            "total_items",
            "total_sales",
            "average_item_price",
            "average_order_value",
            "previous_month_sales",
            "next_month_sales",
            "sales_difference",
            "mom_growth_pct",
            "cumulative_sales",
            "moving_avg_3_month",
            "sales_rank",
            "performance_category",
            "is_missing_month"
        )
        .orderBy("sales_month")
    )

    final_df.cache()

    print("\n===== MONTHLY ANALYTICS =====")

    final_df.show(50, truncate=False)


    # ========================================================
    # 18. DISPLAY TOP FIVE SALES MONTHS
    # ========================================================

    print("\n===== TOP FIVE SALES MONTHS =====")

    (
        final_df
        .select(
            "sales_month",
            "total_sales",
            "total_orders",
            "sales_rank"
        )
        .orderBy(
            F.col("sales_rank").asc(),
            F.col("sales_month").asc()
        )
        .show(5, truncate=False)
    )


    # ========================================================
    # 19. DISPLAY NEGATIVE GROWTH MONTHS
    # ========================================================

    print("\n===== NEGATIVE GROWTH MONTHS =====")

    (
        final_df
        .filter(
            (F.col("mom_growth_pct") < 0)
            & (F.col("is_missing_month") == 0)
        )
        .select(
            "sales_month",
            "total_sales",
            "previous_month_sales",
            "mom_growth_pct"
        )
        .orderBy("sales_month")
        .show(50, truncate=False)
    )


    # ========================================================
    # 20. ANALYZE SPARK EXECUTION PLAN
    # ========================================================

    print("\n===== SPARK EXECUTION PLAN =====")

    final_df.explain(mode="formatted")


    # ========================================================
    # 21. VALIDATE BEFORE WRITING
    # ========================================================

    print("\nValidating calculated analytics...")

    calculated_sales = (
        final_df
        .agg(F.sum("total_sales"))
        .first()[0]
    )

    calculated_items = (
        final_df
        .agg(F.sum("total_items"))
        .first()[0]
    )

    if calculated_sales != source_sales:
        raise ValueError(
            "Sales reconciliation failed"
        )

    if calculated_items != source_count:
        raise ValueError(
            "Item reconciliation failed"
        )


    # ========================================================
    # 22. SAVE CURATED PARQUET DATASET
    # ========================================================

    print("\nSaving monthly analytics...")

    (
        final_df.write
        .mode("overwrite")
        .parquet(OUTPUT_PATH.as_posix())
    )

    print("Monthly analytics saved successfully!")


    # ========================================================
    # 23. READ SAVED DATASET
    # ========================================================

    saved_df = spark.read.parquet(
        OUTPUT_PATH.as_posix()
    )


    # ========================================================
    # 24. VALIDATE SAVED DATA
    # ========================================================

    print("\n===== MONTHLY WINDOW VALIDATION =====")

    target_count = saved_df.count()

    unique_months = (
        saved_df
        .select("sales_month")
        .distinct()
        .count()
    )

    duplicate_months = (
        saved_df
        .groupBy("sales_month")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    target_sales = (
        saved_df
        .agg(F.sum("total_sales"))
        .first()[0]
    )

    target_items = (
        saved_df
        .agg(F.sum("total_items"))
        .first()[0]
    )

    target_orders = (
        saved_df
        .agg(F.sum("total_orders"))
        .first()[0]
    )

    final_cumulative_sales = (
        saved_df
        .orderBy(F.col("sales_month").desc())
        .select("cumulative_sales")
        .first()[0]
    )

    invalid_rankings = (
        saved_df
        .filter(
            F.col("sales_rank").isNull()
            | (F.col("sales_rank") < 1)
        )
        .count()
    )

    invalid_growth = (
        saved_df
        .filter(
            (F.col("previous_month_sales") == 0)
            & F.col("mom_growth_pct").isNotNull()
        )
        .count()
    )

    sales_difference = (
        source_sales - target_sales
    )

    print("Source item records:", source_count)
    print("Target item records:", target_items)
    print("Source distinct orders:", source_orders)
    print("Target order count:", target_orders)
    print("Calendar months:", calendar_count)
    print("Target months:", target_count)
    print("Unique months:", unique_months)
    print("Missing source months:", missing_months)
    print("Duplicate months:", duplicate_months)
    print("Source sales:", source_sales)
    print("Target sales:", target_sales)
    print("Sales difference:", sales_difference)
    print("Final cumulative sales:", final_cumulative_sales)
    print("Invalid rankings:", invalid_rankings)
    print("Invalid growth calculations:", invalid_growth)

    if (
        source_count == target_items
        and source_orders == target_orders
        and calendar_count == target_count
        and target_count == unique_months
        and duplicate_months == 0
        and sales_difference == 0
        and final_cumulative_sales == source_sales
        and invalid_rankings == 0
        and invalid_growth == 0
    ):

        print("\n========================================")
        print("MONTHLY WINDOW VALIDATION PASSED")
        print("========================================")

    else:

        raise ValueError(
            "Monthly analytics validation failed"
        )


    # ========================================================
    # 25. RELEASE CACHED DATA
    # ========================================================

    prepared_df.unpersist()

    monthly_sales.unpersist()

    final_df.unpersist()

    print("\nMonthly analytics completed successfully!")


# ============================================================
# 26. ERROR HANDLING
# ============================================================

except Exception as error:

    print("\n===== MONTHLY ANALYTICS FAILED =====")

    print("Error:", error)

    raise


# ============================================================
# 27. STOP SPARK SESSION
# ============================================================

finally:

    spark.stop()

    print("\nSpark session stopped.")