
CREATE TABLE IF NOT EXISTS warehouse.fact_order_items (

    order_id VARCHAR(32) NOT NULL,

    order_item_id INTEGER NOT NULL,

    customer_key BIGINT NOT NULL,

    product_key BIGINT NOT NULL,

    seller_key BIGINT NOT NULL,

    purchase_date_key INTEGER NOT NULL,

    shipping_limit_date_key INTEGER,

    order_status VARCHAR(30) NOT NULL,

    price NUMERIC(14, 2) NOT NULL,

    freight_value NUMERIC(14, 2) NOT NULL,

    item_total NUMERIC(14, 2)
        GENERATED ALWAYS AS (
            price + freight_value
        ) STORED,

    PRIMARY KEY (order_id, order_item_id),

    FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customers(customer_key),

    FOREIGN KEY (product_key)
        REFERENCES warehouse.dim_products(product_key),

    FOREIGN KEY (seller_key)
        REFERENCES warehouse.dim_sellers(seller_key),

    FOREIGN KEY (purchase_date_key)
        REFERENCES warehouse.dim_date(date_key),

    FOREIGN KEY (shipping_limit_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CHECK (order_item_id > 0),

    CHECK (price >= 0),

    CHECK (freight_value >= 0)
);


CREATE INDEX IF NOT EXISTS idx_items_customer
ON warehouse.fact_order_items(customer_key);


CREATE INDEX IF NOT EXISTS idx_items_product
ON warehouse.fact_order_items(product_key);


CREATE INDEX IF NOT EXISTS idx_items_seller
ON warehouse.fact_order_items(seller_key);


CREATE INDEX IF NOT EXISTS idx_items_purchase_date
ON warehouse.fact_order_items(purchase_date_key);
