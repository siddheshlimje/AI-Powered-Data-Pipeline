import pandas as pd

from sqlalchemy import text
from database_connection import engine


def upsert_dimension(df, table_name, key_column):

    if df.empty:
        raise ValueError("Source dimension is empty")

    if df[key_column].isna().any():
        raise ValueError("Missing dimension keys")

    if df[key_column].duplicated().any():
        raise ValueError("Duplicate dimension keys")

    columns = df.columns.tolist()

    column_names = ", ".join(columns)

    parameters = ", ".join(
        f":{column}" for column in columns
    )

    updates = ", ".join(
        f"{column} = EXCLUDED.{column}"
        for column in columns
        if column != key_column
    )

    query = text(f"""
        INSERT INTO warehouse.{table_name}
        ({column_names})

        VALUES ({parameters})

        ON CONFLICT ({key_column})

        DO UPDATE SET {updates}
    """)

    records = (
        df.astype(object)
        .where(pd.notna(df), None)
        .to_dict(orient="records")
    )

    batch_size = 5000

    with engine.begin() as connection:

        before_count = connection.execute(
            text(f"""
                SELECT COUNT(*)
                FROM warehouse.{table_name}
            """)
        ).scalar_one()

        print("Records before loading:", before_count)

        for start in range(
            0, len(records), batch_size
        ):

            batch = records[start:start + batch_size]

            connection.execute(query, batch)

            print(
                "Processed:",
                start + len(batch),
                "/",
                len(records)
            )

        after_count = connection.execute(
            text(f"""
                SELECT COUNT(*)
                FROM warehouse.{table_name}
            """)
        ).scalar_one()

        if after_count != len(df):
            raise ValueError(
                f"Row count mismatch: {table_name}"
            )

        print("Records after loading:", after_count)

    print(f"{table_name}: Validation PASSED")