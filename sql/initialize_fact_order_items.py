
from pathlib import Path
from sqlalchemy import text
from database_connection import engine


SQL_FILE = (
    Path(__file__).resolve().parent
    / "create_fact_order_items.sql"
)


def initialize_fact_order_items():

    print("Creating fact_order_items table...")

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:

        connection.exec_driver_sql(sql_script)

    print("Fact order items table created successfully!")


def verify_table():

    query = text("""
        SELECT
            column_name,
            data_type,
            is_generated
        FROM information_schema.columns
        WHERE table_schema = 'warehouse'
        AND table_name = 'fact_order_items'
        ORDER BY ordinal_position
    """)

    with engine.connect() as connection:

        result = connection.execute(query)

        print("\n===== TABLE STRUCTURE =====")

        for row in result:

            print(
                row[0],
                "|",
                row[1],
                "| Generated:",
                row[2]
            )


if __name__ == "__main__":

    initialize_fact_order_items()

    verify_table()
