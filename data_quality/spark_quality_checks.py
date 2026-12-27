from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter
from uuid import uuid4
import json

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel

from spark_utils import (
    create_spark_session,
    RAW_DIR,
    PROCESSED_DIR
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_DIR = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_DIR / "data"

CURATED_DIR = DATA_DIR / "curated" / "spark"

QUALITY_DIR = DATA_DIR / "quality"

REPORT_DIR = QUALITY_DIR / "reports"

QUARANTINE_DIR = QUALITY_DIR / "quarantine"

VALIDATED_DIR = QUALITY_DIR / "validated"

OPTIMIZED_PATH = CURATED_DIR / "optimized_orders"

INTEGRATED_PATH = PROCESSED_DIR / "integrated_orders"

SOURCE_PATH = RAW_DIR / "olist_order_items_dataset.csv"

RUN_ID = (
    datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    + "_"
    + uuid4().hex[:8]
)

RUN_TIMESTAMP = datetime.now(timezone.utc).isoformat()

RUN_REPORT_DIR = REPORT_DIR / RUN_ID

RUN_QUARANTINE_DIR = QUARANTINE_DIR / RUN_ID

RUN_VALIDATED_DIR = VALIDATED_DIR / RUN_ID

RUN_REPORT_DIR.mkdir(
    parents=True,
    exist_ok=True
)


# ============================================================
# 2. REQUIRED COLUMNS
# ============================================================

REQUIRED_COLUMNS = [
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "customer_id",
    "price",
    "freight_value",
    "item_total",
    "order_purchase_timestamp",
    "order_delivered_customer_date",
    "order_status",
    "product_category_name"
]


# ============================================================
# 3. HELPER FUNCTION TO CHECK PARQUET DATA
# ============================================================

def has_parquet_files(path):

    return (
        path.exists()
        and any(path.rglob("*.parquet"))
    )


# ============================================================
# 4. HELPER FUNCTION FOR MISSING VALUES
# ============================================================

def is_missing(column_name):

    return (
        F.col(column_name).isNull()
        | (
            F.trim(
                F.col(column_name).cast("string")
            ) == ""
        )
    )


# ============================================================
# 5. HELPER FUNCTION TO CREATE QUALITY REPORT
# ============================================================

def create_report(
    rule_id,
    rule_name,
    severity,
    failed_records,
    total_records,
    unit="records"
):

    if unit == "records" and total_records > 0:

        failure_percentage = round(
            (failed_records / total_records) * 100,
            4
        )

    else:

        failure_percentage = None

    if failed_records == 0:

        status = "PASSED"

    elif severity == "WARNING":

        status = "WARNING"

    else:

        status = "FAILED"

    return {
        "run_id": RUN_ID,
        "execution_timestamp": RUN_TIMESTAMP,
        "rule_id": rule_id,
        "rule_name": rule_name,
        "severity": severity,
        "failed_count": int(failed_records),
        "unit": unit,
        "total_records": int(total_records),
        "failure_percentage": failure_percentage,
        "status": status
    }


# ============================================================
# 6. HELPER FUNCTION TO SAVE JSON
# ============================================================

def save_json(data, output_path):

    with open(
        output_path,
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
# 7. MAIN DATA QUALITY PIPELINE
# ============================================================

def main():

    spark = create_spark_session(
        "Olist Automated Data Quality"
    )

    start_time = perf_counter()

    checked_df = None

    quality_results = []

    try:

        print("\n========================================")
        print("AUTOMATED DATA QUALITY FRAMEWORK")
        print("========================================")

        print("Run ID:", RUN_ID)

        print("Execution timestamp:", RUN_TIMESTAMP)


        # ====================================================
        # 8. SELECT INPUT DATASET
        # ====================================================

        if has_parquet_files(OPTIMIZED_PATH):

            input_path = OPTIMIZED_PATH

        elif has_parquet_files(INTEGRATED_PATH):

            input_path = INTEGRATED_PATH

            print(
                "Optimized dataset unavailable. "
                "Using integrated orders."
            )

        else:

            raise FileNotFoundError(
                "No Parquet dataset found. "
                "Run Spark integration first."
            )

        print("\nInput dataset:", input_path)

        df = spark.read.parquet(
            input_path.as_posix()
        )


        # ====================================================
        # 9. VALIDATE SCHEMA
        # ====================================================

        print("\nChecking required columns...")

        missing_columns = [
            column
            for column in REQUIRED_COLUMNS
            if column not in df.columns
        ]

        if missing_columns:

            raise ValueError(
                f"Missing columns: {missing_columns}"
            )

        print("Schema validation passed!")


        # ====================================================
        # 10. READ ORIGINAL SOURCE DATA
        # ====================================================

        if not SOURCE_PATH.exists():

            raise FileNotFoundError(
                f"Source file missing: {SOURCE_PATH}"
            )

        source_df = (
            spark.read
            .option("header", True)
            .option("mode", "FAILFAST")
            .csv(SOURCE_PATH.as_posix())
            .select(
                "order_id",

                F.col("order_item_id")
                .cast("integer")
                .alias("order_item_id"),

                F.col("price")
                .cast("decimal(18,2)")
                .alias("price")
            )
        )

        source_metrics = (
            source_df
            .agg(
                F.count("*").alias("row_count"),

                F.sum("price").alias("total_sales"),

                F.count("price").alias("valid_prices")
            )
            .first()
        )

        source_count = source_metrics["row_count"]

        source_sales = source_metrics["total_sales"]

        if source_count == 0:

            raise ValueError(
                "Source dataset is empty"
            )

        if source_metrics["valid_prices"] != source_count:

            raise ValueError(
                "Invalid source price values"
            )

        print("Source records:", source_count)

        print("Source sales:", source_sales)


        # ====================================================
        # 11. DETECT DUPLICATE RECORDS
        # ====================================================

        duplicate_window = (
            Window.partitionBy(
                "order_id",
                "order_item_id"
            )
        )

        df = df.withColumn(
            "_duplicate_count",

            F.count("*").over(
                duplicate_window
            )
        )


        # ====================================================
        # 12. DEFINE MONETARY AND DATE COLUMNS
        # ====================================================

        price = F.col("price").cast(
            "decimal(18,2)"
        )

        freight = F.col("freight_value").cast(
            "decimal(18,2)"
        )

        item_total = F.col("item_total").cast(
            "decimal(18,2)"
        )

        purchase_date = F.to_timestamp(
            "order_purchase_timestamp"
        )

        delivery_date = F.to_timestamp(
            "order_delivered_customer_date"
        )


        # ====================================================
        # 13. DEFINE REUSABLE VALIDATION RULES
        # ====================================================

        rules = [

            (
                "DQ001",
                "Missing order ID",
                "CRITICAL",
                is_missing("order_id")
            ),

            (
                "DQ002",
                "Invalid order item ID",
                "CRITICAL",

                F.col("order_item_id")
                .cast("integer").isNull()

                | (
                    F.col("order_item_id")
                    .cast("integer") <= 0
                )
            ),

            (
                "DQ003",
                "Missing product ID",
                "CRITICAL",
                is_missing("product_id")
            ),

            (
                "DQ004",
                "Missing seller ID",
                "CRITICAL",
                is_missing("seller_id")
            ),

            (
                "DQ005",
                "Missing customer ID",
                "CRITICAL",
                is_missing("customer_id")
            ),

            (
                "DQ006",
                "Invalid product price",
                "CRITICAL",

                price.isNull()
                | (price <= 0)
            ),

            (
                "DQ007",
                "Invalid freight value",
                "CRITICAL",

                freight.isNull()
                | (freight < 0)
            ),

            (
                "DQ008",
                "Incorrect item total",
                "CRITICAL",

                item_total.isNull()
                | price.isNull()
                | freight.isNull()
                | (
                    item_total != price + freight
                )
            ),

            (
                "DQ009",
                "Duplicate order item",
                "CRITICAL",

                F.col("_duplicate_count") > 1
            ),

            (
                "DQ010",
                "Missing purchase timestamp",
                "CRITICAL",

                purchase_date.isNull()
            ),

            (
                "DQ011",
                "Delivery before purchase",
                "CRITICAL",

                delivery_date.isNotNull()
                & purchase_date.isNotNull()
                & (delivery_date < purchase_date)
            ),

            (
                "DQ012",
                "Missing product category",
                "WARNING",

                is_missing("product_category_name")
            ),

            (
                "DQ013",
                "Delivered order without delivery date",
                "WARNING",

                (F.col("order_status") == "delivered")
                & delivery_date.isNull()
            )
        ]


        # ====================================================
        # 14. APPLY VALIDATION RULES
        # ====================================================

        print("\nApplying data quality rules...")

        checked_df = df

        critical_reasons = []

        warning_reasons = []

        for rule_id, name, severity, condition in rules:

            checked_df = checked_df.withColumn(
                rule_id,

                F.when(
                    condition,
                    1
                ).otherwise(0)
            )

            reason = F.when(
                F.col(rule_id) == 1,

                F.lit(
                    f"{rule_id}: {name}"
                )
            )

            if severity == "CRITICAL":

                critical_reasons.append(reason)

            else:

                warning_reasons.append(reason)


        # ====================================================
        # 15. GENERATE FAILURE REASONS
        # ====================================================

        checked_df = (
            checked_df

            .withColumn(
                "failure_reasons",

                F.concat_ws(
                    " | ",
                    *critical_reasons
                )
            )

            .withColumn(
                "warning_reasons",

                F.concat_ws(
                    " | ",
                    *warning_reasons
                )
            )

            .withColumn(
                "quality_status",

                F.when(
                    F.col("failure_reasons") != "",
                    "FAILED"
                )

                .when(
                    F.col("warning_reasons") != "",
                    "WARNING"
                )

                .otherwise("PASSED")
            )

            .withColumn(
                "quality_run_id",
                F.lit(RUN_ID)
            )

            .withColumn(
                "quality_checked_at",
                F.lit(RUN_TIMESTAMP)
            )
        )

        checked_df = checked_df.persist(
            StorageLevel.MEMORY_AND_DISK
        )


        # ====================================================
        # 16. CALCULATE QUALITY METRICS
        # ====================================================

        metric_expressions = [

            F.count("*").alias("total_records"),

            F.sum(price).alias("total_sales"),

            F.sum(
                F.when(
                    F.col("quality_status") == "FAILED",
                    1
                ).otherwise(0)
            ).alias("failed_records"),

            F.sum(
                F.when(
                    F.col("quality_status") == "WARNING",
                    1
                ).otherwise(0)
            ).alias("warning_records")
        ]

        for rule_id, name, severity, condition in rules:

            metric_expressions.append(
                F.sum(
                    F.col(rule_id)
                ).alias(rule_id)
            )

        metrics = (
            checked_df
            .agg(*metric_expressions)
            .first()
        )

        total_records = metrics["total_records"]

        if total_records == 0:

            raise ValueError(
                "Target dataset is empty"
            )

        target_sales = metrics["total_sales"]

        failed_records = metrics["failed_records"]

        warning_records = metrics["warning_records"]

        valid_records = (
            total_records - failed_records
        )

        clean_records = (
            valid_records - warning_records
        )


        # ====================================================
        # 17. GENERATE ROW-LEVEL QUALITY REPORTS
        # ====================================================

        for rule_id, name, severity, condition in rules:

            result = create_report(
                rule_id,
                name,
                severity,
                metrics[rule_id],
                total_records
            )

            quality_results.append(result)


        # ====================================================
        # 18. RECORD COUNT RECONCILIATION
        # ====================================================

        count_difference = abs(
            source_count - total_records
        )

        quality_results.append(
            create_report(
                "DQ014",
                "Source and target record count mismatch",
                "CRITICAL",
                count_difference,
                source_count,
                unit="count_difference"
            )
        )


        # ====================================================
        # 19. FINANCIAL RECONCILIATION
        # ====================================================

        sales_difference = (
            source_sales - target_sales
            if target_sales is not None
            else None
        )

        sales_mismatch = (
            1
            if sales_difference is None
            or sales_difference != 0
            else 0
        )

        quality_results.append(
            create_report(
                "DQ015",
                "Source and target sales mismatch",
                "CRITICAL",
                sales_mismatch,
                source_count,
                unit="failed_check"
            )
        )


        # ====================================================
        # 20. ORDER-ITEM KEY RECONCILIATION
        # ====================================================

        source_keys = source_df.select(
            "order_id",
            "order_item_id"
        )

        target_keys = checked_df.select(
            "order_id",

            F.col("order_item_id")
            .cast("integer")
            .alias("order_item_id")
        )

        missing_target_keys = (
            source_keys
            .exceptAll(target_keys)
            .count()
        )

        unexpected_target_keys = (
            target_keys
            .exceptAll(source_keys)
            .count()
        )

        key_mismatch_count = (
            missing_target_keys
            + unexpected_target_keys
        )

        quality_results.append(
            create_report(
                "DQ016",
                "Source and target item key mismatch",
                "CRITICAL",
                key_mismatch_count,
                source_count,
                unit="key_differences"
            )
        )


        # ====================================================
        # 21. CALCULATE QUALITY SCORE
        # ====================================================

        quality_score = round(
            (valid_records / total_records) * 100,
            4
        )

        critical_failures = sum(
            1
            for result in quality_results
            if result["status"] == "FAILED"
        )

        warning_failures = sum(
            1
            for result in quality_results
            if result["status"] == "WARNING"
        )

        passed_rules = sum(
            1
            for result in quality_results
            if result["status"] == "PASSED"
        )


        # ====================================================
        # 22. DISPLAY QUALITY REPORT
        # ====================================================

        print("\n===== DATA QUALITY RESULTS =====")

        for result in quality_results:

            print(
                result["rule_id"],
                "|",
                result["rule_name"],
                "|",
                result["status"],
                "| Issues:",
                result["failed_count"]
            )


        # ====================================================
        # 23. SEPARATE VALID AND INVALID RECORDS
        # ====================================================

        internal_columns = [
            rule[0]
            for rule in rules
        ] + ["_duplicate_count"]

        valid_df = (
            checked_df
            .filter(
                F.col("quality_status") != "FAILED"
            )
            .drop(*internal_columns)
        )

        quarantine_df = (
            checked_df
            .filter(
                F.col("quality_status") == "FAILED"
            )
            .drop(*internal_columns)
        )


        # ====================================================
        # 24. SAVE QUARANTINED RECORDS
        # ====================================================

        if failed_records > 0:

            print("\nSaving quarantined records...")

            (
                quarantine_df.write
                .mode("errorifexists")
                .parquet(
                    RUN_QUARANTINE_DIR.as_posix()
                )
            )

            quarantine_count = (
                spark.read
                .parquet(
                    RUN_QUARANTINE_DIR.as_posix()
                )
                .count()
            )

            if quarantine_count != failed_records:

                raise ValueError(
                    "Quarantine count mismatch"
                )

            print(
                "Quarantined records:",
                quarantine_count
            )

        else:

            print("\nNo records require quarantine.")


        # ====================================================
        # 25. GENERATE SUMMARY REPORT
        # ====================================================

        if critical_failures > 0:

            pipeline_status = "FAILED"

        elif warning_failures > 0:

            pipeline_status = "PASSED_WITH_WARNINGS"

        else:

            pipeline_status = "PASSED"

        summary = {

            "run_id": RUN_ID,

            "execution_timestamp": RUN_TIMESTAMP,

            "input_dataset": str(input_path),

            "source_records": source_count,

            "target_records": total_records,

            "clean_records": clean_records,

            "valid_records_including_warnings":
                valid_records,

            "quarantined_records": failed_records,

            "warning_only_records": warning_records,

            "source_sales": str(source_sales),

            "target_sales": str(target_sales),

            "sales_difference": str(sales_difference),

            "missing_target_keys": missing_target_keys,

            "unexpected_target_keys":
                unexpected_target_keys,

            "quality_score": quality_score,

            "total_rules": len(quality_results),

            "passed_rules": passed_rules,

            "critical_failures": critical_failures,

            "warnings": warning_failures,

            "pipeline_status": pipeline_status,

            "published": False
        }

        save_json(
            quality_results,
            RUN_REPORT_DIR / "quality_results.json"
        )

        save_json(
            summary,
            RUN_REPORT_DIR / "quality_summary.json"
        )


        # ====================================================
        # 26. ENFORCE DATA QUALITY GATE
        # ====================================================

        if critical_failures > 0:

            print("\n===== CRITICAL QUALITY FAILURE =====")

            print(
                "Validated dataset publication blocked."
            )

            print("Report location:", RUN_REPORT_DIR)

            raise ValueError(
                f"{critical_failures} critical "
                "quality rules failed"
            )


        # ====================================================
        # 27. PUBLISH VALIDATED DATASET
        # ====================================================

        print("\nPublishing validated records...")

        (
            valid_df.write
            .mode("errorifexists")
            .option("compression", "snappy")
            .parquet(
                RUN_VALIDATED_DIR.as_posix()
            )
        )

        saved_count = (
            spark.read
            .parquet(
                RUN_VALIDATED_DIR.as_posix()
            )
            .count()
        )

        if saved_count != valid_records:

            raise ValueError(
                "Validated dataset count mismatch"
            )

        if saved_count + failed_records != total_records:

            raise ValueError(
                "Record reconciliation failed"
            )


        # ====================================================
        # 28. UPDATE SUCCESSFUL RUN INFORMATION
        # ====================================================

        elapsed_time = round(
            perf_counter() - start_time,
            2
        )

        summary["published"] = True

        summary["validated_dataset"] = str(
            RUN_VALIDATED_DIR
        )

        summary["execution_seconds"] = elapsed_time

        save_json(
            summary,
            RUN_REPORT_DIR / "quality_summary.json"
        )

        latest_run = {
            "run_id": RUN_ID,
            "validated_dataset": str(
                RUN_VALIDATED_DIR
            ),
            "quality_score": quality_score,
            "status": pipeline_status
        }

        temporary_pointer = (
            QUALITY_DIR / f"latest_{RUN_ID}.tmp"
        )

        save_json(
            latest_run,
            temporary_pointer
        )

        temporary_pointer.replace(
            QUALITY_DIR / "latest_successful_run.json"
        )


        # ====================================================
        # 29. DISPLAY FINAL SUMMARY
        # ====================================================

        print("\n========================================")
        print("FINAL DATA QUALITY SUMMARY")
        print("========================================")

        print("Source records:", source_count)

        print("Target records:", total_records)

        print("Clean records:", clean_records)

        print("Valid records:", valid_records)

        print("Warning-only records:", warning_records)

        print("Quarantined records:", failed_records)

        print("Source sales:", source_sales)

        print("Target sales:", target_sales)

        print("Sales difference:", sales_difference)

        print("Missing target keys:", missing_target_keys)

        print(
            "Unexpected target keys:",
            unexpected_target_keys
        )

        print("Total quality rules:", len(quality_results))

        print("Passed rules:", passed_rules)

        print("Critical failures:", critical_failures)

        print("Warning rules:", warning_failures)

        print("Quality score:", quality_score, "%")

        print("Pipeline status:", pipeline_status)

        print("Execution time:", elapsed_time, "seconds")

        print("Report location:", RUN_REPORT_DIR)

        print(
            "Validated dataset:",
            RUN_VALIDATED_DIR
        )

        print("\n========================================")
        print("DATA QUALITY VALIDATION PASSED")
        print("========================================")


    except Exception as error:

        print("\n===== DATA QUALITY PIPELINE FAILED =====")

        print("Error:", error)

        error_report = {
            "run_id": RUN_ID,
            "execution_timestamp": RUN_TIMESTAMP,
            "status": "FAILED",
            "error_message": str(error)
        }

        save_json(
            error_report,
            RUN_REPORT_DIR / "error_report.json"
        )

        raise


    finally:

        if checked_df is not None:

            checked_df.unpersist()

        spark.stop()

        print("\nSpark session stopped.")


# ============================================================
# 30. EXECUTE PIPELINE
# ============================================================

if __name__ == "__main__":

    main()