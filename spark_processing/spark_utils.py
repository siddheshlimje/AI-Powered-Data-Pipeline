from pathlib import Path

from pyspark.sql import SparkSession


PROJECT_DIR = Path(__file__).resolve().parents[1]

RAW_DIR = PROJECT_DIR / "data" / "raw" / "olist"

PROCESSED_DIR = (
    PROJECT_DIR / "data" / "processed" / "spark"
)


def create_spark_session(app_name):

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def read_csv(spark, filename, schema):

    file_path = RAW_DIR / filename

    if not file_path.exists():

        raise FileNotFoundError(
            f"Source file not found: {file_path}"
        )

    return (
        spark.read
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .option(
            "timestampFormat",
            "yyyy-MM-dd HH:mm:ss"
        )
        .schema(schema)
        .csv(file_path.as_posix())
    )