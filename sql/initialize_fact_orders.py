
from pathlib import Path
from sqlalchemy import text
from database_connection import engine


SQL_DIR = Path(__file__).resolve().parent

SQL_FILE = SQL_DIR / "create_fact_orders.sql"


def initialize_fact_orders():

    print("Creating fact_orders table...")

    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    with engine.begin() as connection:

        connection.exec_driver_sql(sql_script)

    print("Fact orders table created successfully!")


def verify_fact_orders():

    query = text("""
        SELECT
            column_name,
            data_type,
            is_nullable
        FROM information_schema.columns
        WHERE table_schema = 'warehouse'
        AND table_name = 'fact_orders'
        ORDER BY ordinal_position
    """)

    with engine.connect() as connection:

        result = connection.execute(query)

        print("\n===== FACT ORDERS STRUCTURE =====")

        for row in result:

            print(
                row[0],
                "|",
                row[1],
                "| Nullable:",
                row[2]
            )


if __name__ == "__main__":

    initialize_fact_orders()

    verify_fact_orders()
