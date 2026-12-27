from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4
import json

from pyspark.sql import functions as F
from pyspark import StorageLevel

from spark_utils import (
    create_spark_session,
    RAW_DIR
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_DIR / "data"

QUALITY_DIR = DATA_DIR / "quality"

ML_DIR = DATA_DIR / "machine_learning"

LATEST_QUALITY_RUN = (
    QUALITY_DIR / "latest_successful_run.json"
)

PRODUCTS_PATH = (
    RAW_DIR / "olist_products_dataset.csv"
)

RUN_ID = (
    datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    + "_"
    + uuid4().hex[:8]
)

RUN_DIR = ML_DIR / "runs" / RUN_ID

FEATURES_PATH = RUN_DIR / "features"

TRAIN_PATH = RUN_DIR / "train"

TEST_PATH = RUN_DIR / "test"

REPORT_PATH = RUN_DIR / "feature_report.json"

RUN_DIR.mkdir(
    parents=True,
    exist_ok=True
)


# ============================================================
# 2. DEFINE FEATURE COLUMNS
# ============================================================

FEATURE_COLUMNS = [
    "purchase_month",
    "purchase_day_of_week",
    "purchase_hour",
    "is_weekend",
    "estimated_delivery_days",
    "total_items",
    "unique_products",
    "unique_sellers",
    "total_product_value",
    "total_freight_value",
    "total_order_value",
    "average_item_price",
    "freight_ratio",
    "is_interstate",
    "total_weight_g",
    "total_volume_cm3",
    "missing_product_details",
    "missing_location"
]

TARGET_COLUMN = "is_late_delivery"

IDENTIFIER_COLUMNS = [
    "order_id",
    "order_purchase_timestamp"
]

FORBIDDEN_FEATURES = {
    "order_id",
    "order_status",
    "order_delivered_customer_date",
    "delivery_delay_days",
    "actual_delivery_days",
    "review_score",
    "is_late_delivery"
}


# ============================================================
# 3. HELPER FUNCTION TO SAVE JSON
# ============================================================

def save_json(data, path):

    with open(
        path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            data,
            file,
            indent=4,
            default=str
        )


# ============================================================
# 4. LOAD LATEST VALIDATED DATASET
# ============================================================

def get_validated_dataset():

    if not LATEST_QUALITY_RUN.exists():

        raise FileNotFoundError(
            "Quality report missing. "
            "Run Exercise 22 first."
        )

    with open(
        LATEST_QUALITY_RUN,
        "r",
        encoding="utf-8"
    ) as file:

        quality_metadata = json.load(file)

    if quality_metadata["status"] not in [
        "PASSED",
        "PASSED_WITH_WARNINGS"
    ]:

        raise ValueError(
            "Latest quality run is not successful"
        )

    quality_run_id = quality_metadata["run_id"]

    validated_path = (
        QUALITY_DIR
        / "validated"
        / quality_run_id
    )

    if not any(
        validated_path.rglob("*.parquet")
    ):

        raise FileNotFoundError(
            f"Validated Parquet files missing: "
            f"{validated_path}"
        )

    return validated_path, quality_metadata


# ============================================================
# 5. HELPER FUNCTION TO CALCULATE CLASS DISTRIBUTION
# ============================================================

def class_distribution(df):

    rows = (
        df.groupBy(TARGET_COLUMN)
        .count()
        .collect()
    )

    return {
        str(row[TARGET_COLUMN]): row["count"]
        for row in rows
    }


# ============================================================
# 6. HELPER FUNCTION TO VALIDATE SAVED DATA
# ============================================================

def validate_saved_dataset(
    spark,
    path,
    expected_count
):

    saved_df = spark.read.parquet(
        path.as_posix()
    )

    saved_count = saved_df.count()

    if saved_count != expected_count:

        raise ValueError(
            f"Saved dataset count mismatch: {path}"
        )

    print(
        path.name,
        "validation passed:",
        saved_count
    )


# ============================================================
# 7. MAIN FEATURE ENGINEERING PIPELINE
# ============================================================

def main():

    spark = create_spark_session(
        "Olist ML Feature Engineering"
    )

    start_time = perf_counter()

    source_df = None

    model_df = None

    try:

        print("\n========================================")
        print("MACHINE LEARNING FEATURE ENGINEERING")
        print("========================================")

        print("Run ID:", RUN_ID)

        print("Spark version:", spark.version)


        # ====================================================
        # 8. READ VALIDATED DATA
        # ====================================================

        input_path, quality_metadata = (
            get_validated_dataset()
        )

        print("\nReading validated dataset...")

        print("Input path:", input_path)

        print(
            "Quality score:",
            quality_metadata["quality_score"]
        )

        source_df = (
            spark.read
            .parquet(input_path.as_posix())
            .persist(
                StorageLevel.MEMORY_AND_DISK
            )
        )

        source_count = source_df.count()

        print("Source item records:", source_count)

        if source_count == 0:

            raise ValueError(
                "Validated dataset is empty"
            )


        # ====================================================
        # 9. VALIDATE REQUIRED COLUMNS
        # ====================================================

        required_columns = [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value",
            "customer_state",
            "seller_state",
            "order_status",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date"
        ]

        missing_columns = [
            column
            for column in required_columns
            if column not in source_df.columns
        ]

        if missing_columns:

            raise ValueError(
                f"Missing required columns: "
                f"{missing_columns}"
            )

        print("Required columns validation passed!")

        source_orders = (
            source_df
            .select("order_id")
            .distinct()
            .count()
        )

        print("Distinct source orders:", source_orders)


        # ====================================================
        # 10. READ PRODUCT MASTER DATA
        # ====================================================

        print("\nReading product master data...")

        if not PRODUCTS_PATH.exists():

            raise FileNotFoundError(
                f"Product dataset missing: "
                f"{PRODUCTS_PATH}"
            )

        products = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .csv(PRODUCTS_PATH.as_posix())
            .select(
                "product_id",

                F.col("product_weight_g")
                .cast("double")
                .alias("_weight"),

                F.col("product_length_cm")
                .cast("double")
                .alias("_length"),

                F.col("product_height_cm")
                .cast("double")
                .alias("_height"),

                F.col("product_width_cm")
                .cast("double")
                .alias("_width")
            )
        )

        product_count = products.count()

        unique_products = (
            products
            .select("product_id")
            .distinct()
            .count()
        )

        if (
            product_count != unique_products
            or products.filter(
                F.col("product_id").isNull()
            ).count() > 0
        ):

            raise ValueError(
                "Invalid product master keys"
            )

        print("Product records:", product_count)


        # ====================================================
        # 11. JOIN PRODUCT ATTRIBUTES
        # ====================================================

        print("\nJoining product attributes...")

        enriched_df = (
            source_df.join(
                F.broadcast(products),
                on="product_id",
                how="left"
            )
        )

        enriched_count = enriched_df.count()

        print("Enriched item records:", enriched_count)

        if enriched_count != source_count:

            raise ValueError(
                "Product join caused row multiplication"
            )


        # ====================================================
        # 12. PREPARE ITEM-LEVEL FEATURES
        # ====================================================

        print("\nCreating item-level features...")

        customer_state = F.upper(
            F.trim(F.col("customer_state"))
        )

        seller_state = F.upper(
            F.trim(F.col("seller_state"))
        )

        location_missing = (
            customer_state.isNull()
            | seller_state.isNull()
            | (customer_state == "")
            | (seller_state == "")
            | customer_state.isin(
                "UNKNOWN", "N/A"
            )
            | seller_state.isin(
                "UNKNOWN", "N/A"
            )
        )

        physical_details_missing = (
            F.col("_weight").isNull()
            | F.col("_length").isNull()
            | F.col("_height").isNull()
            | F.col("_width").isNull()
            | (F.col("_weight") <= 0)
            | (F.col("_length") <= 0)
            | (F.col("_height") <= 0)
            | (F.col("_width") <= 0)
        )

        enriched_df = (
            enriched_df

            .withColumn(
                "_price",
                F.col("price").cast("decimal(18,2)")
            )

            .withColumn(
                "_freight",
                F.col("freight_value")
                .cast("decimal(18,2)")
            )

            .withColumn(
                "_purchase_ts",
                F.to_timestamp(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "_estimated_date",
                F.to_date(
                    "order_estimated_delivery_date"
                )
            )

            .withColumn(
                "_actual_ts",
                F.to_timestamp(
                    "order_delivered_customer_date"
                )
            )

            .withColumn(
                "_missing_location",

                F.when(
                    location_missing,
                    1
                ).otherwise(0)
            )

            .withColumn(
                "_interstate",

                F.when(
                    location_missing,
                    0
                )

                .when(
                    customer_state != seller_state,
                    1
                )

                .otherwise(0)
            )

            .withColumn(
                "_missing_product_details",

                F.when(
                    physical_details_missing,
                    1
                ).otherwise(0)
            )

            .withColumn(
                "_valid_weight",

                F.when(
                    F.col("_weight") > 0,
                    F.col("_weight")
                ).otherwise(0.0)
            )

            .withColumn(
                "_volume",

                F.when(
                    (F.col("_length") > 0)
                    & (F.col("_height") > 0)
                    & (F.col("_width") > 0),

                    F.col("_length")
                    * F.col("_height")
                    * F.col("_width")
                ).otherwise(0.0)
            )
        )


        # ====================================================
        # 13. VALIDATE ORDER METADATA CONSISTENCY
        # ====================================================

        inconsistent_orders = (
            enriched_df
            .groupBy("order_id")
            .agg(
                F.countDistinct(
                    F.struct(
                        "_purchase_ts",
                        "_estimated_date",
                        "_actual_ts",
                        "order_status"
                    )
                ).alias("metadata_versions")
            )
            .filter(
                F.col("metadata_versions") > 1
            )
            .count()
        )

        print(
            "Orders with inconsistent metadata:",
            inconsistent_orders
        )

        if inconsistent_orders > 0:

            raise ValueError(
                "Conflicting order metadata detected"
            )


        # ====================================================
        # 14. AGGREGATE TO ORDER LEVEL
        # ====================================================

        print("\nAggregating order items...")

        orders_df = (
            enriched_df
            .groupBy("order_id")
            .agg(

                F.first("_purchase_ts")
                .alias("order_purchase_timestamp"),

                F.first("_estimated_date")
                .alias("_estimated_date"),

                F.first("_actual_ts")
                .alias("_actual_ts"),

                F.first("order_status")
                .alias("_order_status"),

                F.count("*")
                .alias("total_items"),

                F.countDistinct("product_id")
                .alias("unique_products"),

                F.countDistinct("seller_id")
                .alias("unique_sellers"),

                F.sum("_price")
                .alias("total_product_value"),

                F.sum("_freight")
                .alias("total_freight_value"),

                F.round(
                    F.avg("_price"),
                    2
                ).alias("average_item_price"),

                F.max("_interstate")
                .alias("is_interstate"),

                F.sum("_valid_weight")
                .alias("total_weight_g"),

                F.sum("_volume")
                .alias("total_volume_cm3"),

                F.max("_missing_product_details")
                .alias("missing_product_details"),

                F.max("_missing_location")
                .alias("missing_location")
            )
        )

        aggregated_count = orders_df.count()

        print("Aggregated orders:", aggregated_count)

        if aggregated_count != source_orders:

            raise ValueError(
                "Order aggregation count mismatch"
            )


        # ====================================================
        # 15. SELECT ORDERS WITH KNOWN DELIVERY OUTCOMES
        # ====================================================

        print("\nSelecting labeled orders...")

        labeled_df = orders_df.filter(

            (F.col("_order_status") == "delivered")

            & F.col(
                "order_purchase_timestamp"
            ).isNotNull()

            & F.col("_actual_ts").isNotNull()

            & F.col("_estimated_date").isNotNull()

            & (
                F.col("_actual_ts")
                >= F.col("order_purchase_timestamp")
            )

            & (
                F.col("_estimated_date")
                >= F.to_date(
                    "order_purchase_timestamp"
                )
            )
        )


        # ====================================================
        # 16. CREATE TEMPORAL FEATURES
        # ====================================================

        print("\nCreating temporal features...")

        features_df = (
            labeled_df

            .withColumn(
                "purchase_month",

                F.month(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "purchase_day_of_week",

                F.dayofweek(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "purchase_hour",

                F.hour(
                    "order_purchase_timestamp"
                )
            )

            .withColumn(
                "is_weekend",

                F.when(
                    F.col(
                        "purchase_day_of_week"
                    ).isin(1, 7),

                    1
                ).otherwise(0)
            )

            .withColumn(
                "estimated_delivery_days",

                F.datediff(
                    F.col("_estimated_date"),

                    F.to_date(
                        "order_purchase_timestamp"
                    )
                )
            )
        )


        # ====================================================
        # 17. CREATE FINANCIAL FEATURES
        # ====================================================

        print("\nCreating financial features...")

        features_df = (
            features_df

            .withColumn(
                "total_order_value",

                F.col("total_product_value")
                + F.col("total_freight_value")
            )

            .withColumn(
                "freight_ratio",

                F.when(
                    F.col("total_product_value") > 0,

                    F.round(
                        F.col("total_freight_value")
                        / F.col("total_product_value"),
                        6
                    )
                )
            )
        )


        # ====================================================
        # 18. CREATE TARGET VARIABLE
        # ====================================================

        print("\nCreating target variable...")

        features_df = features_df.withColumn(

            TARGET_COLUMN,

            F.when(

                F.to_date("_actual_ts")
                > F.col("_estimated_date"),

                1

            ).otherwise(0)
        )


        # ====================================================
        # 19. PREVENT FEATURE LEAKAGE
        # ====================================================

        leaked_features = (
            set(FEATURE_COLUMNS)
            .intersection(FORBIDDEN_FEATURES)
        )

        if leaked_features:

            raise ValueError(
                f"Forbidden features detected: "
                f"{leaked_features}"
            )

        print("Feature allowlist validation passed!")

        # Retain actual timestamp temporarily
        # only for chronological split eligibility.

        model_df = (
            features_df.select(
                *IDENTIFIER_COLUMNS,
                *FEATURE_COLUMNS,
                TARGET_COLUMN,
                "_actual_ts"
            )
            .persist(
                StorageLevel.MEMORY_AND_DISK
            )
        )

        labeled_count = model_df.count()

        excluded_orders = (
            aggregated_count - labeled_count
        )

        print("Labeled orders:", labeled_count)

        print("Excluded orders:", excluded_orders)

        print("Feature count:", len(FEATURE_COLUMNS))

        if labeled_count < 100:

            raise ValueError(
                "Insufficient labeled orders"
            )


        # ====================================================
        # 20. VALIDATE FEATURE VALUES
        # ====================================================

        print("\nValidating engineered features...")

        null_expressions = [

            F.sum(
                F.when(
                    F.col(column).isNull()
                    | F.isnan(
                        F.col(column).cast("double")
                    ),
                    1
                ).otherwise(0)
            ).alias(column)

            for column in FEATURE_COLUMNS
        ]

        null_metrics = (
            model_df
            .agg(*null_expressions)
            .first()
            .asDict()
        )

        invalid_features = {
            column: count
            for column, count in null_metrics.items()
            if count > 0
        }

        print(
            "Features with missing values:",
            invalid_features
        )

        if invalid_features:

            raise ValueError(
                "Missing ML features detected"
            )

        duplicate_orders = (
            model_df
            .groupBy("order_id")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        invalid_targets = (
            model_df.filter(
                F.col(TARGET_COLUMN).isNull()
                | ~F.col(TARGET_COLUMN).isin(0, 1)
            )
            .count()
        )

        invalid_values = (
            model_df.filter(

                (F.col("total_items") <= 0)

                | (F.col("total_product_value") <= 0)

                | (F.col("total_freight_value") < 0)

                | (F.col("estimated_delivery_days") < 0)

                | (F.col("freight_ratio") < 0)

                | (F.col("unique_sellers") <= 0)

                | (
                    F.col("unique_sellers")
                    > F.col("total_items")
                )

                | (
                    F.col("unique_products")
                    > F.col("total_items")
                )
            )
            .count()
        )

        print("Duplicate orders:", duplicate_orders)

        print("Invalid targets:", invalid_targets)

        print("Invalid feature records:", invalid_values)

        if (
            duplicate_orders > 0
            or invalid_targets > 0
            or invalid_values > 0
        ):

            raise ValueError(
                "Feature validation failed"
            )


        # ====================================================
        # 21. ANALYZE TARGET DISTRIBUTION
        # ====================================================

        print("\n===== TARGET DISTRIBUTION =====")

        distribution = class_distribution(model_df)

        on_time_orders = distribution.get("0", 0)

        late_orders = distribution.get("1", 0)

        late_percentage = round(
            (late_orders / labeled_count) * 100,
            4
        )

        print("On-time orders:", on_time_orders)

        print("Late orders:", late_orders)

        print(
            "Late delivery percentage:",
            late_percentage,
            "%"
        )

        if on_time_orders == 0 or late_orders == 0:

            raise ValueError(
                "Both target classes are required"
            )


        # ====================================================
        # 22. CREATE CHRONOLOGICAL TRAIN-TEST SPLIT
        # ====================================================

        print("\nCreating chronological split...")

        timestamp_df = model_df.withColumn(
            "_purchase_epoch",
            F.col(
                "order_purchase_timestamp"
            ).cast("long")
        )

        cutoff_epoch = int(

            timestamp_df.approxQuantile(
                "_purchase_epoch",
                [0.80],
                0.001
            )[0]
        )

        cutoff_date = datetime.fromtimestamp(
            cutoff_epoch,
            tz=timezone.utc
        )

        print("Training cutoff:", cutoff_date)

        # Only include training outcomes that
        # were available before the cutoff.

        train_internal = timestamp_df.filter(

            (F.col("_purchase_epoch") < cutoff_epoch)

            & (
                F.col("_actual_ts").cast("long")
                < cutoff_epoch
            )
        )

        test_internal = timestamp_df.filter(

            F.col("_purchase_epoch") >= cutoff_epoch
        )

        pending_at_cutoff = timestamp_df.filter(

            (F.col("_purchase_epoch") < cutoff_epoch)

            & (
                F.col("_actual_ts").cast("long")
                >= cutoff_epoch
            )
        ).count()


        # ====================================================
        # 23. REMOVE INTERNAL AND FUTURE COLUMNS
        # ====================================================

        final_columns = (
            IDENTIFIER_COLUMNS
            + FEATURE_COLUMNS
            + [TARGET_COLUMN]
        )

        final_df = model_df.select(*final_columns)

        train_df = train_internal.select(
            *final_columns
        )

        test_df = test_internal.select(
            *final_columns
        )

        train_count = train_df.count()

        test_count = test_df.count()

        print("Training records:", train_count)

        print("Testing records:", test_count)

        print(
            "Pending deliveries excluded at cutoff:",
            pending_at_cutoff
        )

        if train_count == 0 or test_count == 0:

            raise ValueError(
                "Training or testing dataset is empty"
            )


        # ====================================================
        # 24. VALIDATE TRAIN-TEST SPLIT
        # ====================================================

        print("\nValidating chronological split...")

        overlap_count = (
            train_df.select("order_id")
            .join(
                test_df.select("order_id"),
                on="order_id",
                how="inner"
            )
            .count()
        )

        train_max_date = (
            train_df
            .agg(
                F.max("order_purchase_timestamp")
            )
            .first()[0]
        )

        test_min_date = (
            test_df
            .agg(
                F.min("order_purchase_timestamp")
            )
            .first()[0]
        )

        print("Last training purchase:", train_max_date)

        print("First testing purchase:", test_min_date)

        print("Overlapping orders:", overlap_count)

        if overlap_count != 0:

            raise ValueError(
                "Train-test overlap detected"
            )

        if train_max_date >= test_min_date:

            raise ValueError(
                "Chronological split failed"
            )

        if (
            train_count
            + test_count
            + pending_at_cutoff
            != labeled_count
        ):

            raise ValueError(
                "Train-test record reconciliation failed"
            )

        train_distribution = class_distribution(
            train_df
        )

        test_distribution = class_distribution(
            test_df
        )

        print(
            "Training class distribution:",
            train_distribution
        )

        print(
            "Testing class distribution:",
            test_distribution
        )

        if (
            len(train_distribution) != 2
            or len(test_distribution) != 2
        ):

            raise ValueError(
                "Both splits require both target classes"
            )


        # ====================================================
        # 25. DISPLAY FEATURE STATISTICS
        # ====================================================

        print("\n===== FEATURE STATISTICS =====")

        (
            final_df.select(
                "total_items",
                "total_product_value",
                "total_freight_value",
                "estimated_delivery_days",
                "total_weight_g",
                "freight_ratio"
            )
            .describe()
            .show(truncate=False)
        )

        print("\n===== SAMPLE ML FEATURES =====")

        final_df.show(5, truncate=False)


        # ====================================================
        # 26. SAVE COMPLETE FEATURE DATASET
        # ====================================================

        print("\nSaving complete feature dataset...")

        (
            final_df.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(FEATURES_PATH.as_posix())
        )


        # ====================================================
        # 27. SAVE TRAINING DATASET
        # ====================================================

        print("\nSaving training dataset...")

        (
            train_df.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(TRAIN_PATH.as_posix())
        )


        # ====================================================
        # 28. SAVE TESTING DATASET
        # ====================================================

        print("\nSaving testing dataset...")

        (
            test_df.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(TEST_PATH.as_posix())
        )


        # ====================================================
        # 29. VALIDATE SAVED DATASETS
        # ====================================================

        print("\nValidating saved datasets...")

        validate_saved_dataset(
            spark,
            FEATURES_PATH,
            labeled_count
        )

        validate_saved_dataset(
            spark,
            TRAIN_PATH,
            train_count
        )

        validate_saved_dataset(
            spark,
            TEST_PATH,
            test_count
        )


        # ====================================================
        # 30. GENERATE FEATURE ENGINEERING REPORT
        # ====================================================

        elapsed_time = round(
            perf_counter() - start_time,
            2
        )

        report = {

            "run_id": RUN_ID,

            "quality_run_id":
                quality_metadata["run_id"],

            "source_item_records": source_count,

            "distinct_source_orders": source_orders,

            "aggregated_orders": aggregated_count,

            "labeled_orders": labeled_count,

            "excluded_orders": excluded_orders,

            "feature_count": len(FEATURE_COLUMNS),

            "feature_columns": FEATURE_COLUMNS,

            "target_column": TARGET_COLUMN,

            "on_time_orders": on_time_orders,

            "late_orders": late_orders,

            "late_delivery_percentage":
                late_percentage,

            "training_records": train_count,

            "testing_records": test_count,

            "pending_at_cutoff": pending_at_cutoff,

            "training_distribution":
                train_distribution,

            "testing_distribution":
                test_distribution,

            "cutoff_date": cutoff_date.isoformat(),

            "duplicate_orders": duplicate_orders,

            "overlapping_orders": overlap_count,

            "invalid_targets": invalid_targets,

            "invalid_features": invalid_features,

            "execution_seconds": elapsed_time,

            "validation_status": "PASSED"
        }

        save_json(
            report,
            REPORT_PATH
        )


        # ====================================================
        # 31. UPDATE LATEST SUCCESSFUL FEATURE RUN
        # ====================================================

        latest_run = {

            "run_id": RUN_ID,

            "quality_run_id":
                quality_metadata["run_id"],

            "feature_columns": FEATURE_COLUMNS,

            "target_column": TARGET_COLUMN,

            "features_path": str(FEATURES_PATH),

            "train_path": str(TRAIN_PATH),

            "test_path": str(TEST_PATH),

            "status": "PASSED"
        }

        temp_pointer = (
            ML_DIR / f"latest_{RUN_ID}.tmp"
        )

        save_json(
            latest_run,
            temp_pointer
        )

        temp_pointer.replace(
            ML_DIR / "latest_feature_run.json"
        )


        # ====================================================
        # 32. FINAL VALIDATION SUMMARY
        # ====================================================

        print("\n========================================")
        print("FEATURE ENGINEERING SUMMARY")
        print("========================================")

        print("Source item records:", source_count)

        print("Distinct orders:", source_orders)

        print("Labeled orders:", labeled_count)

        print("Excluded orders:", excluded_orders)

        print("Feature count:", len(FEATURE_COLUMNS))

        print("On-time orders:", on_time_orders)

        print("Late orders:", late_orders)

        print(
            "Late delivery percentage:",
            late_percentage,
            "%"
        )

        print("Training records:", train_count)

        print("Testing records:", test_count)

        print("Pending at cutoff:", pending_at_cutoff)

        print("Duplicate orders:", duplicate_orders)

        print("Overlapping orders:", overlap_count)

        print("Invalid target values:", invalid_targets)

        print("Execution time:", elapsed_time, "seconds")

        print("Output directory:", RUN_DIR)

        print("\n========================================")
        print("FEATURE ENGINEERING VALIDATION PASSED")
        print("========================================")


    except Exception as error:

        print("\n===== FEATURE ENGINEERING FAILED =====")

        print("Error:", error)

        error_report = {

            "run_id": RUN_ID,

            "status": "FAILED",

            "error_message": str(error)
        }

        save_json(
            error_report,
            RUN_DIR / "error_report.json"
        )

        raise


    finally:

        if source_df is not None:

            source_df.unpersist()

        if model_df is not None:

            model_df.unpersist()

        spark.stop()

        print("\nSpark session stopped.")


# ============================================================
# 33. EXECUTE PIPELINE
# ============================================================

if __name__ == "__main__":

    main()