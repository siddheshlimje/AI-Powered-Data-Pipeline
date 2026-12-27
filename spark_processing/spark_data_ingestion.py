from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

ORDERS_FILE = RAW_DIR / "olist_orders_dataset.csv"


def main():

    spark = (
        SparkSession.builder
        .appName("Olist Spark Data Ingestion")
        .master("local[*]")
        .getOrCreate()
    )

    try:

        spark.sparkContext.setLogLevel("WARN")

        print("===== OLIST SPARK INGESTION =====")

        # Read the orders CSV file

        orders = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(ORDERS_FILE))
        )

        # Display sample records

        print("\nFirst 5 records:")

        orders.show(5, truncate=False)

        # Display schema

        print("\nOrders schema:")

        orders.printSchema()

        # Dataset statistics

        print("Total rows:", orders.count())

        print("Total columns:", len(orders.columns))

        print(
            "Number of partitions:",
            orders.rdd.getNumPartitions()
        )

        # Analyze order statuses

        print("\nOrder status distribution:")

        (
            orders.groupBy("order_status")
            .count()
            .orderBy("count", ascending=False)
            .show()
        )

        print("\nSPARK INGESTION PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()