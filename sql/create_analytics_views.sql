CREATE SCHEMA IF NOT EXISTS analytics;


CREATE OR REPLACE VIEW analytics.v_executive_kpis AS

SELECT
    COUNT(*) AS total_orders,

    COUNT(DISTINCT c.customer_unique_id)
        AS unique_customers,

    SUM(f.payment_total)
        AS total_payment,

    ROUND(AVG(f.payment_total), 2)
        AS average_order_payment,

    ROUND(AVG(f.delivery_days), 2)
        AS average_delivery_days,

    COUNT(*) FILTER (
        WHERE f.order_status = 'delivered'
    ) AS delivered_orders,

    COUNT(*) FILTER (
        WHERE f.order_status = 'canceled'
    ) AS canceled_orders,

    COUNT(*) FILTER (
        WHERE f.is_payment_missing = 1
    ) AS missing_payments,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE f.is_late_delivery = 0
        )
        / NULLIF(COUNT(f.is_late_delivery), 0),
        2
    ) AS on_time_delivery_pct

FROM warehouse.fact_orders f

JOIN warehouse.dim_customers c
    ON f.customer_key = c.customer_key;


-- ==========================================
-- VIEW 2: DAILY SALES
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_daily_sales AS

WITH observation_period AS (
    SELECT
        MIN(purchase_date_key) AS start_key,
        MAX(purchase_date_key) AS end_key
    FROM warehouse.fact_orders
)

SELECT
    d.full_date AS sales_date,
    d.year,
    d.month,
    d.day_name,
    d.is_weekend,
    COUNT(f.order_id) AS total_orders,
    COUNT(f.payment_total) AS known_payment_orders,

    CASE
        WHEN COUNT(f.order_id) = 0
            THEN 0::NUMERIC
        ELSE SUM(f.payment_total)
    END AS total_payment,

    ROUND(AVG(f.payment_total), 2)
        AS average_order_payment

FROM warehouse.dim_date d

CROSS JOIN observation_period p

LEFT JOIN warehouse.fact_orders f
    ON d.date_key = f.purchase_date_key

WHERE d.date_key BETWEEN p.start_key AND p.end_key

GROUP BY
    d.full_date,
    d.year,
    d.month,
    d.day_name,
    d.is_weekend;


-- ==========================================
-- VIEW 3: MONTHLY SALES
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_monthly_sales AS

WITH monthly_sales AS (
    SELECT
        DATE_TRUNC('month', sales_date)::DATE
            AS sales_month,

        SUM(total_orders) AS total_orders,

        SUM(known_payment_orders)
            AS known_payment_orders,

        SUM(total_payment) AS total_payment

    FROM analytics.v_daily_sales

    GROUP BY 1
),

previous_month AS (
    SELECT
        *,
        LAG(total_payment) OVER (
            ORDER BY sales_month
        ) AS previous_month_payment

    FROM monthly_sales
)

SELECT
    sales_month,
    total_orders,
    total_payment,

    ROUND(
        total_payment /
        NULLIF(known_payment_orders, 0), 2
    ) AS average_order_payment,

    previous_month_payment,

    ROUND(
        100.0 *
        (total_payment - previous_month_payment)
        / NULLIF(previous_month_payment, 0), 2
    ) AS monthly_growth_pct,

    SUM(total_payment) OVER (
        ORDER BY sales_month
        ROWS BETWEEN UNBOUNDED PRECEDING
        AND CURRENT ROW
    ) AS cumulative_payment

FROM previous_month;


-- ==========================================
-- VIEW 4: PRODUCT CATEGORY PERFORMANCE
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_category_performance AS

WITH category_sales AS (
    SELECT
        COALESCE(
            p.product_category_name_english,
            'Unknown'
        ) AS category,

        COUNT(*) AS items_sold,

        COUNT(DISTINCT f.order_id)
            AS total_orders,

        COUNT(DISTINCT f.product_key)
            AS unique_products,

        SUM(f.price) AS total_product_value,

        SUM(f.freight_value) AS total_freight,

        SUM(f.item_total) AS total_item_value,

        ROUND(AVG(f.price), 2)
            AS average_item_price

    FROM warehouse.fact_order_items f

    JOIN warehouse.dim_products p
        ON f.product_key = p.product_key

    GROUP BY 1
)

SELECT
    *,

    DENSE_RANK() OVER (
        ORDER BY total_product_value DESC
    ) AS category_rank,

    ROUND(
        100.0 * total_product_value /
        NULLIF(
            SUM(total_product_value) OVER (), 0
        ), 2
    ) AS sales_contribution_pct

FROM category_sales;


-- ==========================================
-- VIEW 5: SELLER PERFORMANCE
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_seller_performance AS

WITH seller_metrics AS (
    SELECT
        s.seller_id,
        s.seller_city,
        s.seller_state,

        COUNT(*) AS items_sold,

        COUNT(DISTINCT f.order_id)
            AS total_orders,

        COUNT(DISTINCT f.product_key)
            AS unique_products,

        SUM(f.price) AS total_product_value,

        SUM(f.freight_value) AS total_freight,

        ROUND(AVG(f.price), 2)
            AS average_item_price,

        ROUND(AVG(f.freight_value), 2)
            AS average_freight

    FROM warehouse.fact_order_items f

    JOIN warehouse.dim_sellers s
        ON f.seller_key = s.seller_key

    GROUP BY
        s.seller_id,
        s.seller_city,
        s.seller_state
)

SELECT
    *,

    DENSE_RANK() OVER (
        ORDER BY total_product_value DESC
    ) AS seller_rank

FROM seller_metrics;


-- ==========================================
-- VIEW 6: HISTORICAL CUSTOMER VALUE
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_customer_lifetime_value AS

SELECT
    c.customer_unique_id,

    COUNT(*) AS total_orders,

    COUNT(f.payment_total)
        AS known_payment_orders,

    SUM(f.payment_total)
        AS historical_customer_value,

    ROUND(AVG(f.payment_total), 2)
        AS average_order_value,

    MIN(d.full_date)
        AS first_purchase_date,

    MAX(d.full_date)
        AS last_purchase_date,

    MAX(d.full_date) - MIN(d.full_date)
        AS customer_lifespan_days,

    CASE
        WHEN COUNT(*) > 1
            THEN 'Repeat Customer'
        ELSE 'One-time Customer'
    END AS customer_type

FROM warehouse.fact_orders f

JOIN warehouse.dim_customers c
    ON f.customer_key = c.customer_key

JOIN warehouse.dim_date d
    ON f.purchase_date_key = d.date_key

WHERE f.order_status = 'delivered'

GROUP BY c.customer_unique_id;


-- ==========================================
-- VIEW 7: CUSTOMER RETENTION
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_customer_retention AS

SELECT
    customer_type,

    COUNT(*) AS total_customers,

    SUM(total_orders) AS total_orders,

    SUM(historical_customer_value)
        AS total_customer_value,

    ROUND(
        AVG(historical_customer_value), 2
    ) AS average_customer_value,

    ROUND(
        100.0 * COUNT(*) /
        NULLIF(SUM(COUNT(*)) OVER (), 0), 2
    ) AS customer_percentage

FROM analytics.v_customer_lifetime_value

GROUP BY customer_type;


-- ==========================================
-- VIEW 8: RFM CUSTOMER SEGMENTATION
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_customer_rfm AS

WITH reference_date AS (
    SELECT
        MAX(last_purchase_date) + 1
            AS analysis_date

    FROM analytics.v_customer_lifetime_value
),

rfm_base AS (
    SELECT
        c.customer_unique_id,

        r.analysis_date - c.last_purchase_date
            AS recency,

        c.total_orders AS frequency,

        c.historical_customer_value AS monetary

    FROM analytics.v_customer_lifetime_value c

    CROSS JOIN reference_date r

    WHERE c.historical_customer_value IS NOT NULL
),

rfm_scores AS (
    SELECT
        *,

        CEIL(
            5 * CUME_DIST() OVER (
                ORDER BY recency DESC
            )
        )::INTEGER AS r_score,

        CASE
            WHEN frequency >= 5 THEN 5
            WHEN frequency = 4 THEN 4
            WHEN frequency = 3 THEN 3
            WHEN frequency = 2 THEN 2
            ELSE 1
        END AS f_score,

        CEIL(
            5 * CUME_DIST() OVER (
                ORDER BY monetary ASC
            )
        )::INTEGER AS m_score

    FROM rfm_base
)

SELECT
    *,

    CONCAT(r_score, f_score, m_score)
        AS rfm_score,

    r_score + f_score + m_score
        AS total_rfm_score,

    CASE
        WHEN r_score >= 4
             AND f_score >= 4
             AND m_score >= 4
            THEN 'Champions'

        WHEN f_score >= 3
             AND r_score >= 3
            THEN 'Loyal Customers'

        WHEN r_score >= 4
             AND frequency = 1
            THEN 'New or Recent Customers'

        WHEN r_score <= 2
             AND m_score >= 4
            THEN 'At Risk High Value'

        WHEN r_score <= 2
             AND f_score <= 2
            THEN 'Inactive Customers'

        ELSE 'Regular Customers'

    END AS customer_segment

FROM rfm_scores;


-- ==========================================
-- VIEW 9: ML FORECASTING FEATURES
-- ==========================================

CREATE OR REPLACE VIEW analytics.v_forecasting_features AS

SELECT
    sales_date,
    year,
    month,
    day_name,
    is_weekend,
    total_orders,
    total_payment,

    LAG(total_payment, 1) OVER (
        ORDER BY sales_date
    ) AS payment_lag_1,

    LAG(total_payment, 7) OVER (
        ORDER BY sales_date
    ) AS payment_lag_7,

    LAG(total_payment, 30) OVER (
        ORDER BY sales_date
    ) AS payment_lag_30,

    CASE
        WHEN COUNT(total_payment) OVER (
            ORDER BY sales_date
            ROWS BETWEEN 7 PRECEDING
            AND 1 PRECEDING
        ) = 7

        THEN ROUND(
            AVG(total_payment) OVER (
                ORDER BY sales_date
                ROWS BETWEEN 7 PRECEDING
                AND 1 PRECEDING
            ), 2
        )
    END AS moving_avg_7,

    CASE
        WHEN COUNT(total_payment) OVER (
            ORDER BY sales_date
            ROWS BETWEEN 30 PRECEDING
            AND 1 PRECEDING
        ) = 30

        THEN ROUND(
            AVG(total_payment) OVER (
                ORDER BY sales_date
                ROWS BETWEEN 30 PRECEDING
                AND 1 PRECEDING
            ), 2
        )
    END AS moving_avg_30

FROM analytics.v_daily_sales;
