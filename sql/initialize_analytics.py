
from pathlib import Path

from sqlalchemy import text

from database_connection import engine


SQL_DIR = Path(__file__).resolve().parent

SQL_FILES = [
    "create_analytics_views.sql",
    "create_materialized_views.sql"
]

EXPECTED_COUNTS = {
    "fact_orders": 99441,
    "fact_order_items": 112650
}

EXPECTED_VIEWS = {
    "v_executive_kpis",
    "v_daily_sales",
    "v_monthly_sales",
    "v_category_performance",
    "v_seller_performance",
    "v_customer_lifetime_value",
    "v_customer_retention",
    "v_customer_rfm",
    "v_forecasting_features"
}


# 1. Verify warehouse readiness

def validate_warehouse():

    print("Checking warehouse readiness...")

    with engine.connect() as connection:

        for table_name, expected in EXPECTED_COUNTS.items():

            query = text(f"""
                SELECT COUNT(*)
                FROM warehouse.{table_name}
            """)

            actual = connection.execute(
                query
            ).scalar_one()

            print(
                table_name,
                "| Expected:", expected,
                "| Actual:", actual
            )

            if actual != expected:

                raise ValueError(
                    f"Warehouse not ready: {table_name}"
                )

    print("Warehouse readiness: PASSED")


# 2. Create analytics objects

def initialize_analytics():

    print("\nInitializing analytics layer...")

    with engine.begin() as connection:

        for file_name in SQL_FILES:

            file_path = SQL_DIR / file_name

            print("Executing:", file_name)

            sql_script = file_path.read_text(
                encoding="utf-8"
            )

            connection.exec_driver_sql(
                sql_script
            )

            print("Completed:", file_name)

    print("Analytics layer created successfully!")


# 3. Verify views and materialized views

def verify_analytics():

    with engine.connect() as connection:

        views = set(
            connection.execute(
                text("""
                    SELECT table_name
                    FROM information_schema.views
                    WHERE table_schema = 'analytics'
                """)
            ).scalars()
        )

        missing_views = EXPECTED_VIEWS - views

        if missing_views:

            raise ValueError(
                f"Missing analytics views: {missing_views}"
            )

        materialized_views = set(
            connection.execute(
                text("""
                    SELECT matviewname
                    FROM pg_matviews
                    WHERE schemaname = 'analytics'
                    AND ispopulated = TRUE
                """)
            ).scalars()
        )

        if "mv_monthly_sales" not in materialized_views:

            raise ValueError(
                "Materialized view missing or unpopulated"
            )

        print("\n===== ANALYTICS VIEWS =====")

        for view in sorted(EXPECTED_VIEWS):

            count = connection.execute(
                text(f"""
                    SELECT COUNT(*)
                    FROM analytics.{view}
                """)
            ).scalar_one()

            print(view, "| Records:", count)

            if count == 0:

                raise ValueError(
                    f"Empty analytics view: {view}"
                )

        print("\n===== MATERIALIZED VIEWS =====")

        for view in sorted(materialized_views):

            print(view)

        # Reconcile analytics payment totals

        reconciliation = connection.execute(
            text("""
                SELECT
                    (
                        SELECT SUM(payment_total)
                        FROM warehouse.fact_orders
                    ) AS warehouse_payment,

                    (
                        SELECT SUM(total_payment)
                        FROM analytics.v_daily_sales
                    ) AS daily_payment,

                    (
                        SELECT SUM(total_payment)
                        FROM analytics.v_monthly_sales
                    ) AS monthly_payment,

                    (
                        SELECT SUM(total_payment)
                        FROM analytics.mv_monthly_sales
                    ) AS materialized_payment
            """)
        ).one()

        print("\n===== PAYMENT RECONCILIATION =====")

        print("Warehouse:", reconciliation[0])
        print("Daily:", reconciliation[1])
        print("Monthly:", reconciliation[2])
        print("Materialized:", reconciliation[3])

        if (
            reconciliation[0] is None
            or len(set(reconciliation)) != 1
        ):

            raise ValueError(
                "Analytics payment reconciliation failed"
            )

    print("\nValidation result: PASSED")


# 4. Main execution

if __name__ == "__main__":

    print("===== ANALYTICS INITIALIZATION =====\n")

    validate_warehouse()

    initialize_analytics()

    verify_analytics()
