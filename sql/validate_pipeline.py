from decimal import Decimal

from sqlalchemy import text

from database_connection import engine


EXPECTED_COUNTS = {
    "dim_customers": 99441,
    "dim_products": 32951,
    "dim_sellers": 3095,
    "fact_orders": 99441,
    "fact_order_items": 112650
}

EXPECTED_PAYMENT = Decimal("16008872.12")


def validate_pipeline():

    print("===== FINAL PIPELINE VALIDATION =====")

    with engine.connect() as connection:

        # 1. Validate warehouse row counts

        for table_name, expected in EXPECTED_COUNTS.items():

            actual = connection.execute(
                text(f"""
                    SELECT COUNT(*)
                    FROM warehouse.{table_name}
                """)
            ).scalar_one()

            print(
                table_name,
                "| Expected:", expected,
                "| Actual:", actual
            )

            if actual != expected:
                raise ValueError(
                    f"Row count mismatch: {table_name}"
                )

        # 2. Validate date dimension continuity

        calendar = connection.execute(
            text("""
                SELECT
                    COUNT(*),
                    MAX(full_date) - MIN(full_date) + 1
                FROM warehouse.dim_date
            """)
        ).one()

        if calendar[0] == 0 or calendar[0] != calendar[1]:
            raise ValueError(
                "Calendar contains missing dates"
            )

        print("Calendar validation: PASSED")

        # 3. Validate warehouse payment totals

        warehouse_payment = connection.execute(
            text("""
                SELECT SUM(payment_total)
                FROM warehouse.fact_orders
            """)
        ).scalar_one()

        if warehouse_payment != EXPECTED_PAYMENT:
            raise ValueError(
                f"Warehouse payment mismatch: {warehouse_payment}"
            )

        print("Warehouse payments:", warehouse_payment)

        # 4. Validate analytics payment totals

        analytics_payment = connection.execute(
            text("""
                SELECT SUM(total_payment)
                FROM analytics.mv_monthly_sales
            """)
        ).scalar_one()

        if analytics_payment != warehouse_payment:
            raise ValueError(
                "Analytics payment mismatch"
            )

        print("Analytics payments:", analytics_payment)

        # 5. Validate duplicate order item keys

        duplicates = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM (
                    SELECT order_id, order_item_id
                    FROM warehouse.fact_order_items
                    GROUP BY order_id, order_item_id
                    HAVING COUNT(*) > 1
                ) duplicate_items
            """)
        ).scalar_one()

        if duplicates > 0:
            raise ValueError(
                "Duplicate order item keys detected"
            )

        print("Duplicate item keys:", duplicates)

    print("\nALL PIPELINE VALIDATIONS PASSED")


if __name__ == "__main__":
    validate_pipeline()