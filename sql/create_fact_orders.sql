
CREATE TABLE IF NOT EXISTS warehouse.fact_orders (

    order_id VARCHAR(32) PRIMARY KEY,

    customer_key BIGINT NOT NULL,

    purchase_date_key INTEGER NOT NULL,

    approval_date_key INTEGER,

    carrier_date_key INTEGER,

    delivery_date_key INTEGER,

    estimated_delivery_date_key INTEGER,

    order_status VARCHAR(30) NOT NULL,

    payment_total NUMERIC(14, 2),

    payment_record_count INTEGER,

    payment_types TEXT,

    delivery_days NUMERIC(12, 4),

    approval_hours NUMERIC(12, 4),

    delivery_delay_days INTEGER,

    is_late_delivery SMALLINT,

    is_payment_missing SMALLINT NOT NULL,

    CONSTRAINT fk_order_customer
        FOREIGN KEY (customer_key)
        REFERENCES warehouse.dim_customers(customer_key),

    CONSTRAINT fk_purchase_date
        FOREIGN KEY (purchase_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT fk_approval_date
        FOREIGN KEY (approval_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT fk_carrier_date
        FOREIGN KEY (carrier_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT fk_delivery_date
        FOREIGN KEY (delivery_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT fk_estimated_delivery_date
        FOREIGN KEY (estimated_delivery_date_key)
        REFERENCES warehouse.dim_date(date_key),

    CONSTRAINT chk_payment_total
        CHECK (payment_total >= 0),

    CONSTRAINT chk_payment_record_count
        CHECK (payment_record_count >= 0),

    CONSTRAINT chk_delivery_days
        CHECK (delivery_days >= 0),

    CONSTRAINT chk_approval_hours
        CHECK (approval_hours >= 0),

    CONSTRAINT chk_late_delivery
        CHECK (is_late_delivery IN (0, 1)),

    CONSTRAINT chk_payment_missing
        CHECK (is_payment_missing IN (0, 1)),

    CONSTRAINT chk_payment_consistency
        CHECK (
            (is_payment_missing = 1 AND payment_total IS NULL)
            OR
            (is_payment_missing = 0 AND payment_total IS NOT NULL)
        )
);


CREATE INDEX IF NOT EXISTS idx_fact_orders_customer
ON warehouse.fact_orders(customer_key);


CREATE INDEX IF NOT EXISTS idx_fact_orders_purchase_date
ON warehouse.fact_orders(purchase_date_key);


CREATE INDEX IF NOT EXISTS idx_fact_orders_delivery_date
ON warehouse.fact_orders(delivery_date_key);


CREATE INDEX IF NOT EXISTS idx_fact_orders_status
ON warehouse.fact_orders(order_status);
