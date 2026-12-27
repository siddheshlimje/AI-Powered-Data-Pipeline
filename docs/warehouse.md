# Warehouse design and reconciliation

[Project overview](../README.md) · [Report gallery](gallery.md)

PostgreSQL stores order and item facts at different levels of detail. The diagram shows shared dimensions. The order ID connects the two facts logically.

```mermaid
erDiagram
    dim_customers ||--o{ fact_orders : customer
    dim_customers ||--o{ fact_order_items : customer
    dim_products ||--o{ fact_order_items : product
    dim_sellers ||--o{ fact_order_items : seller
    dim_date ||--o{ fact_orders : purchase
    dim_date ||--o{ fact_order_items : purchase
    fact_orders ||..o{ fact_order_items : contains
    fact_orders {
        varchar order_id PK
        bigint customer_key FK
        int purchase_date_key FK
        numeric payment_total
        varchar order_status
    }
    fact_order_items {
        varchar order_id PK
        int order_item_id PK
        bigint customer_key FK
        bigint product_key FK
        bigint seller_key FK
        numeric price
        numeric freight_value
    }
```

| Dimension | Key | Interpretation |
|---|---|---|
| dim_customers | customer_key | Use customer_unique_id for repeat-buyer analysis |
| dim_products | product_key | Category names, weight and dimensions |
| dim_sellers | seller_key | Seller city and state |
| dim_date | date_key | One calendar day per row, reused for purchase, approval, carrier, delivery, estimate and shipping limit dates |

## Read-only PostgreSQL checks

Compare warehouse results with the same data snapshot and filters as Power BI. Page 1 uses validated items. Page 2 reconstructs item facts from raw CSVs. The warehouse and report can disagree if their source versions or quality rules differ.

```sql
SELECT COUNT(*) AS items,
       COUNT(DISTINCT order_id) AS represented_orders,
       SUM(price) AS merchandise_brl,
       SUM(freight_value) AS freight_brl,
       ROUND(SUM(price) / NULLIF(COUNT(DISTINCT order_id), 0), 2) AS sales_per_order
FROM warehouse.fact_order_items;
```

Investigate the 775-order difference by status. If the result differs from 775, compare the warehouse item keys with the validated Spark publication.

```sql
SELECT o.order_status, COUNT(*) AS orders_without_items
FROM warehouse.fact_orders AS o
WHERE NOT EXISTS (
    SELECT 1 FROM warehouse.fact_order_items AS i
    WHERE i.order_id = o.order_id
)
GROUP BY o.order_status
ORDER BY orders_without_items DESC;
```

Keep payment totals at order grain. The item subtotal includes merchandise and freight. It need not equal the customer payment total.

```sql
WITH item_rollup AS (
    SELECT order_id, SUM(price + freight_value) AS item_subtotal
    FROM warehouse.fact_order_items
    GROUP BY order_id
)
SELECT COUNT(*) AS orders,
       SUM(o.payment_total) AS payments_brl,
       SUM(i.item_subtotal) AS items_and_freight_brl
FROM warehouse.fact_orders AS o
LEFT JOIN item_rollup AS i ON i.order_id = o.order_id;
```
