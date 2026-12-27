from pathlib import Path
from uuid import uuid4

from spark_utils import (
    create_spark_session,
    PROCESSED_DIR
)


spark = create_spark_session(
    "Spark Parquet Diagnostic Test"
)

try:

    print("\n===== PARQUET DIAGNOSTIC TEST =====")

    print("Spark version:", spark.version)

    print("Output directory:", PROCESSED_DIR)

    print(
        "Hadoop version:",
        spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()
    )

    PROCESSED_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    test_path = (
        PROCESSED_DIR / f"parquet_test_{uuid4().hex[:8]}"
    )

    print("\nCreating test dataset...")

    df = spark.range(1, 6)

    df.show()

    print("\nWriting Parquet files...")

    df.write.parquet(
        test_path.as_posix()
    )

    print("PARQUET WRITE SUCCESSFUL")

    print("\nReading Parquet files...")

    saved_df = spark.read.parquet(
        test_path.as_posix()
    )

    saved_df.show()

    if saved_df.count() != 5:
        raise ValueError("Record count mismatch")

    print("PARQUET READ SUCCESSFUL")

    print("\nGenerated files:")

    for file in test_path.iterdir():
        print(file.name)

    print("\n===== ALL TESTS PASSED =====")

except Exception as error:

    print("\n===== PARQUET TEST FAILED =====")

    print(error)

    raise

finally:

    spark.stop()