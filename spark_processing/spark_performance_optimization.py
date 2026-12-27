from pathlib import Path
from time import perf_counter

from pyspark.sql import functions as F
from pyspark import StorageLevel

from spark_utils import (
    create_spark_session,
    PROCESSED_DIR,
    RAW_DIR
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

CURATED_DIR = (
    PROJECT_DIR / "data" / "curated" / "spark"
)

CURATED_DIR.mkdir(
    parents=True,
    exist_ok=True
)

INPUT_PATH = PROCESSED_DIR / "integrated_orders"

OUTPUT_PATH = CURATED_DIR / "optimized_orders"


# ============================================================
# 2. HELPER FUNCTION TO MEASURE EXECUTION TIME
# ============================================================

def measure_time(description, operation):

    start_time = perf_counter()

    result = operation()

    elapsed_time = perf_counter() - start_time

    print(
        f"{description}: "
        f"{elapsed_time:.4f} seconds"
    )

    return result, elapsed_time


# ============================================================
# 3. HELPER FUNCTION TO ANALYZE PARTITIONS
# ============================================================

def analyze_partitions(df, name):

    print(f"\n===== {name} =====")

    partition_count = df.rdd.getNumPartitions()

    print("Number of partitions:", partition_count)

    distribution = (
        df.withColumn(
            "partition_id",
            F.spark_partition_id()
        )
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
    )

    rows = distribution.collect()

    counts = {
        row["partition_id"]: row["count"]
        for row in rows
    }

    for partition_id in range(partition_count):

        print(
            f"Partition {partition_id}: "
            f"{counts.get(partition_id, 0)} records"
        )

    return partition_count


# ============================================================
# 4. HELPER FUNCTION FOR FINANCIAL VALIDATION
# ============================================================

def calculate_metrics(df):

    return (
        df.agg(
            F.count("*").alias("row_count"),

            F.sum(
                F.col("price").cast("decimal(18,2)")
            ).alias("total_sales")
        )
        .first()
    )


# ============================================================
# 5. HELPER FUNCTION FOR SELLER ANALYTICS
# ============================================================

def seller_analytics(df):

    return (
        df.groupBy("seller_id")
        .agg(
            F.sum("price").alias("total_sales"),

            F.count("*").alias("total_items")
        )
        .orderBy(
            F.col("total_sales").desc(),
            F.col("seller_id").asc()
        )
        .limit(10)
        .collect()
    )


# ============================================================
# 6. MAIN PIPELINE
# ============================================================

def main():

    spark = create_spark_session(
        "Olist Spark Performance Optimization"
    )

    cached_df = None

    start_pipeline = perf_counter()

    try:

        print("\n========================================")
        print("SPARK PERFORMANCE OPTIMIZATION")
        print("========================================")

        print("Spark version:", spark.version)

        print(
            "Default parallelism:",
            spark.sparkContext.defaultParallelism
        )

        print(
            "Shuffle partitions:",
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            )
        )

        print(
            "Adaptive Query Execution:",
            spark.conf.get(
                "spark.sql.adaptive.enabled"
            )
        )


        # ====================================================
        # 7. READ INTEGRATED ORDERS
        # ====================================================

        print("\nReading integrated orders...")

        if not INPUT_PATH.exists():

            raise FileNotFoundError(
                f"Dataset not found: {INPUT_PATH}"
            )

        df = spark.read.parquet(
            INPUT_PATH.as_posix()
        )

        required_columns = [
            "order_id",
            "seller_id",
            "price",
            "purchase_year",
            "purchase_month"
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in df.columns
        ]

        if missing_columns:

            raise ValueError(
                f"Missing columns: {missing_columns}"
            )

        source_metrics = calculate_metrics(df)

        source_count = source_metrics["row_count"]

        source_sales = source_metrics["total_sales"]

        print("Source records:", source_count)

        print("Source merchandise sales:", source_sales)

        if source_count == 0:

            raise ValueError("Source dataset is empty")

        invalid_partition_keys = df.filter(
            F.col("purchase_year").isNull()
            | F.col("purchase_month").isNull()
        ).count()

        if invalid_partition_keys > 0:

            raise ValueError(
                "Missing purchase year or month"
            )


        # ====================================================
        # EXPERIMENT 1: ORIGINAL PARTITIONS
        # ====================================================

        original_partitions = analyze_partitions(
            df,
            "ORIGINAL PARTITIONS"
        )


        # ====================================================
        # EXPERIMENT 2: REPARTITION
        # ====================================================

        print("\nApplying repartition(8)...")

        repartitioned_df = df.repartition(8)

        repartition_count = analyze_partitions(
            repartitioned_df,
            "REPARTITIONED DATA"
        )

        repartition_records = (
            repartitioned_df.count()
        )

        if repartition_records != source_count:

            raise ValueError(
                "Repartition record mismatch"
            )

        print("\nRepartition validation passed!")


        # ====================================================
        # EXPERIMENT 3: COALESCE
        # ====================================================

        print("\nApplying coalesce(2)...")

        coalesced_df = repartitioned_df.coalesce(2)

        coalesce_count = analyze_partitions(
            coalesced_df,
            "COALESCED DATA"
        )

        coalesce_records = coalesced_df.count()

        if coalesce_records != source_count:

            raise ValueError(
                "Coalesce record mismatch"
            )

        print("\nCoalesce validation passed!")


        # ====================================================
        # EXPERIMENT 4: CACHE AND PERSIST
        # ====================================================

        print("\n===== CACHE PERFORMANCE TEST =====")

        analysis_df = (
            df.select(
                "seller_id",
                "price",
                "order_id"
            )
            .filter(
                F.col("price").isNotNull()
            )
        )

        # Warm-up execution

        seller_analytics(analysis_df)

        # Execute without Spark caching

        uncached_result, uncached_time = measure_time(
            "Uncached aggregation",
            lambda: seller_analytics(analysis_df)
        )

        # Persist the dataset

        cached_df = analysis_df.persist(
            StorageLevel.MEMORY_AND_DISK
        )

        # Materialize the cache

        cached_count, cache_build_time = measure_time(
            "Cache materialization",
            lambda: cached_df.count()
        )

        print("Cached records:", cached_count)

        print("Storage level:", cached_df.storageLevel)

        # Execute using cached data

        cached_result, cached_time = measure_time(
            "Cached aggregation",
            lambda: seller_analytics(cached_df)
        )

        if uncached_result != cached_result:

            raise ValueError(
                "Cached aggregation result mismatch"
            )

        if uncached_time > 0:

            improvement = (
                (uncached_time - cached_time)
                / uncached_time
                * 100
            )

            print(
                "Observed runtime change:",
                round(improvement, 2),
                "%"
            )

        cached_df.unpersist(blocking=True)

        cached_df = None

        print("Cache released successfully!")


        # ====================================================
        # EXPERIMENT 5: BROADCAST JOIN
        # ====================================================

        print("\n===== JOIN OPTIMIZATION TEST =====")

        sellers_path = (
            RAW_DIR / "olist_sellers_dataset.csv"
        )

        if not sellers_path.exists():

            raise FileNotFoundError(
                f"Seller file not found: {sellers_path}"
            )

        sellers = (
            spark.read
            .option("header", True)
            .csv(sellers_path.as_posix())
            .select(
                "seller_id",

                F.col("seller_state")
                .alias("lookup_seller_state")
            )
        )

        seller_count = sellers.count()

        unique_sellers = (
            sellers
            .select("seller_id")
            .distinct()
            .count()
        )

        print("Seller records:", seller_count)

        if (
            seller_count != unique_sellers
            or sellers.filter(
                F.col("seller_id").isNull()
            ).count() > 0
        ):

            raise ValueError(
                "Invalid seller dimension"
            )

        order_items = df.select(
            "order_id",
            "seller_id",
            "price"
        )

        # Force a sort-merge join for comparison

        normal_join = (
            order_items.hint("merge")
            .join(
                sellers.hint("merge"),
                on="seller_id",
                how="left"
            )
        )

        print("\nSORT-MERGE JOIN PLAN:")

        normal_join.explain(mode="formatted")

        normal_result, normal_time = measure_time(
            "Sort-merge join",

            lambda: (
                normal_join
                .groupBy("lookup_seller_state")
                .agg(
                    F.count("*").alias("items")
                )
                .orderBy("lookup_seller_state")
                .collect()
            )
        )

        # Broadcast the smaller seller dataset

        broadcast_join = (
            order_items.join(
                F.broadcast(sellers),
                on="seller_id",
                how="left"
            )
        )

        print("\nBROADCAST JOIN PLAN:")

        broadcast_join.explain(mode="formatted")

        broadcast_result, broadcast_time = measure_time(
            "Broadcast join",

            lambda: (
                broadcast_join
                .groupBy("lookup_seller_state")
                .agg(
                    F.count("*").alias("items")
                )
                .orderBy("lookup_seller_state")
                .collect()
            )
        )

        if normal_result != broadcast_result:

            raise ValueError(
                "Join result mismatch"
            )

        joined_count = sum(
            row["items"]
            for row in broadcast_result
        )

        if joined_count != source_count:

            raise ValueError(
                "Join record count mismatch"
            )

        print("\nBroadcast join validation passed!")


        # ====================================================
        # EXPERIMENT 6: DATA SKEW DETECTION
        # ====================================================

        print("\n===== DATA SKEW ANALYSIS =====")

        seller_distribution = (
            df.groupBy("seller_id")
            .count()
            .withColumnRenamed(
                "count",
                "total_items"
            )
        )

        print("\nTop 10 sellers by item volume:")

        (
            seller_distribution
            .orderBy(F.col("total_items").desc())
            .show(10, truncate=False)
        )

        skew_metrics = (
            seller_distribution
            .agg(
                F.max("total_items")
                .alias("maximum_items"),

                F.min("total_items")
                .alias("minimum_items"),

                F.avg("total_items")
                .alias("average_items"),

                F.percentile_approx(
                    "total_items", 0.5
                ).alias("median_items")
            )
            .first()
        )

        maximum_items = skew_metrics["maximum_items"]

        average_items = skew_metrics["average_items"]

        median_items = skew_metrics["median_items"]

        skew_ratio = maximum_items / average_items

        print("Maximum seller items:", maximum_items)

        print(
            "Average seller items:",
            round(average_items, 2)
        )

        print("Median seller items:", median_items)

        print(
            "Maximum-to-average ratio:",
            round(skew_ratio, 2)
        )

        if skew_ratio > 10:

            print(
                "Potential seller-key skew detected"
            )

        else:

            print(
                "No extreme seller-key skew "
                "under this heuristic"
            )

        seller_partitioned = df.repartition(
            8,
            "seller_id"
        )

        analyze_partitions(
            seller_partitioned,
            "SELLER-BASED HASH PARTITIONS"
        )


        # ====================================================
        # EXPERIMENT 7: PARTITIONED PARQUET STORAGE
        # ====================================================

        print("\n===== PARTITIONED PARQUET STORAGE =====")

        optimized_df = df.repartition(
            8,
            "purchase_year",
            "purchase_month"
        )

        write_start = perf_counter()

        (
            optimized_df.write
            .mode("overwrite")
            .option("compression", "snappy")
            .partitionBy(
                "purchase_year",
                "purchase_month"
            )
            .parquet(OUTPUT_PATH.as_posix())
        )

        write_time = perf_counter() - write_start

        print(
            "Partitioned dataset written in:",
            round(write_time, 4),
            "seconds"
        )

        print("Output path:", OUTPUT_PATH)


        # ====================================================
        # EXPERIMENT 8: PARTITION PRUNING
        # ====================================================

        print("\n===== PARTITION PRUNING =====")

        saved_df = spark.read.parquet(
            OUTPUT_PATH.as_posix()
        )

        filtered_df = saved_df.filter(
            (F.col("purchase_year") == 2018)
            & (F.col("purchase_month") == 5)
        )

        print("\nPARTITION PRUNING EXECUTION PLAN:")

        filtered_df.explain(mode="formatted")

        filtered_count = filtered_df.count()

        print(
            "Records for May 2018:",
            filtered_count
        )

        original_filtered_count = (
            df.filter(
                (F.col("purchase_year") == 2018)
                & (F.col("purchase_month") == 5)
            )
            .count()
        )

        if filtered_count != original_filtered_count:

            raise ValueError(
                "Partition pruning validation failed"
            )

        print("Partition pruning validation passed!")


        # ====================================================
        # 9. ADAPTIVE QUERY EXECUTION ANALYSIS
        # ====================================================

        print("\n===== AQE CONFIGURATION =====")

        print(
            "AQE enabled:",
            spark.conf.get(
                "spark.sql.adaptive.enabled"
            )
        )

        print(
            "AQE partition coalescing:",
            spark.conf.get(
                "spark.sql.adaptive.coalescePartitions.enabled"
            )
        )

        print(
            "AQE skew join handling:",
            spark.conf.get(
                "spark.sql.adaptive.skewJoin.enabled"
            )
        )

        aqe_query = (
            saved_df.groupBy("purchase_year")
            .agg(
                F.sum("price").alias("annual_sales")
            )
        )

        aqe_query.collect()

        print("\nFINAL AQE EXECUTION PLAN:")

        aqe_query.explain(mode="formatted")


        # ====================================================
        # 10. VALIDATE OPTIMIZED DATASET
        # ====================================================

        print("\n===== FINAL VALIDATION =====")

        target_metrics = calculate_metrics(saved_df)

        target_count = target_metrics["row_count"]

        target_sales = target_metrics["total_sales"]

        sales_difference = source_sales - target_sales

        parquet_files = list(
            OUTPUT_PATH.rglob("*.parquet")
        )

        parquet_size_mb = sum(
            file.stat().st_size
            for file in parquet_files
        ) / (1024 * 1024)

        print("Source records:", source_count)

        print("Target records:", target_count)

        print("Source sales:", source_sales)

        print("Target sales:", target_sales)

        print("Sales difference:", sales_difference)

        print(
            "Original partitions:",
            original_partitions
        )

        print(
            "Repartitioned partitions:",
            repartition_count
        )

        print(
            "Coalesced partitions:",
            coalesce_count
        )

        print(
            "Generated Parquet files:",
            len(parquet_files)
        )

        print(
            "Parquet size:",
            round(parquet_size_mb, 2),
            "MB"
        )

        print(
            "Uncached time:",
            round(uncached_time, 4),
            "seconds"
        )

        print(
            "Cached time:",
            round(cached_time, 4),
            "seconds"
        )

        print(
            "Cache build time:",
            round(cache_build_time, 4),
            "seconds"
        )

        print(
            "Sort-merge join time:",
            round(normal_time, 4),
            "seconds"
        )

        print(
            "Broadcast join time:",
            round(broadcast_time, 4),
            "seconds"
        )

        if (
            source_count == target_count
            and sales_difference == 0
            and repartition_count == 8
            and coalesce_count == 2
            and len(parquet_files) > 0
        ):

            print("\n===================================")
            print("PERFORMANCE VALIDATION PASSED")
            print("===================================")

        else:

            raise ValueError(
                "Optimization validation failed"
            )

        total_execution_time = (
            perf_counter() - start_pipeline
        )

        print(
            "Total execution time:",
            round(total_execution_time, 2),
            "seconds"
        )


    except Exception as error:

        print("\n===== OPTIMIZATION FAILED =====")

        print("Error:", error)

        raise


    finally:

        if cached_df is not None:

            cached_df.unpersist()

        spark.stop()

        print("\nSpark session stopped.")


# ============================================================
# 11. EXECUTE PIPELINE
# ============================================================

if __name__ == "__main__":

    main()