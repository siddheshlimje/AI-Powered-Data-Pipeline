from pyspark.sql import SparkSession


def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("Olist Spark Learning")
        .master("local[*]")
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )

    return spark


def main():

    spark = create_spark_session()

    try:

        spark.sparkContext.setLogLevel("WARN")

        print("===== SPARK SESSION TEST =====")

        print("Spark version:", spark.version)

        print(
            "Application name:",
            spark.sparkContext.appName
        )

        print(
            "Master:",
            spark.sparkContext.master
        )

        print(
            "Default parallelism:",
            spark.sparkContext.defaultParallelism
        )

        data = [
            (1, "Laptop", 45000),
            (2, "Mobile", 20000),
            (3, "Headphones", 2500),
            (4, "Keyboard", 1500),
            (5, "Monitor", 12000)
        ]

        columns = [
            "product_id",
            "product_name",
            "price"
        ]

        df = spark.createDataFrame(
            data,
            columns
        )

        print("\nProduct DataFrame:")

        df.show()

        print("\nDataFrame Schema:")

        df.printSchema()

        print("Total records:", df.count())

        print("Partitions:", df.rdd.getNumPartitions())

        print("\nSPARK SESSION TEST PASSED")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()