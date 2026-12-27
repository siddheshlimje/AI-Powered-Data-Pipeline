CREATE MATERIALIZED VIEW IF NOT EXISTS
analytics.mv_monthly_sales AS

SELECT *
FROM analytics.v_monthly_sales;


CREATE UNIQUE INDEX IF NOT EXISTS
idx_mv_monthly_sales_month
ON analytics.mv_monthly_sales(sales_month);


REFRESH MATERIALIZED VIEW
analytics.mv_monthly_sales;