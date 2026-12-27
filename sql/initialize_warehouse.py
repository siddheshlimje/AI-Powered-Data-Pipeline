
from pathlib import Path
from sqlalchemy import text
from database_connection import engine

# 1. Define SQL file path
SQL_DIR = Path(__file__).resolve().parent

SQL_FILE = SQL_DIR / "create_warehouse.sql"


# 2. Initialize the warehouse
def initialize_warehouse():

    print("Initializing data warehouse...")

    sql_script = SQL_FILE.read_text(encoding="utf-8")

    try:

        with engine.begin() as connection:

            connection.exec_driver_sql(sql_script)

        print("Warehouse schemas created successfully!")
        print("Dimension tables created successfully!")

    except Exception as error:

        print("Warehouse initialization failed!")
        print(error)
        raise


# 3. Verify created tables
def verify_tables():

    query = text("""
        SELECT
            table_schema,
            table_name
        FROM information_schema.tables
        WHERE table_schema IN (
            'staging',
            'warehouse',
            'analytics'
        )
        AND table_type = 'BASE TABLE'
        ORDER BY table_schema, table_name;
    """)

    with engine.connect() as connection:

        result = connection.execute(query)

        print("\n===== WAREHOUSE TABLES =====")

        for row in result:

            print(f"{row[0]}.{row[1]}")


# 4. Execute the program
if __name__ == "__main__":

    initialize_warehouse()

    verify_tables()
