from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
    DecimalType,
    TimestampType
)


# Orders schema

ORDERS_SCHEMA = StructType([

    StructField("order_id", StringType(), True),

    StructField("customer_id", StringType(), True),

    StructField("order_status", StringType(), True),

    StructField(
        "order_purchase_timestamp",
        TimestampType(), True
    ),

    StructField(
        "order_approved_at",
        TimestampType(), True
    ),

    StructField(
        "order_delivered_carrier_date",
        TimestampType(), True
    ),

    StructField(
        "order_delivered_customer_date",
        TimestampType(), True
    ),

    StructField(
        "order_estimated_delivery_date",
        TimestampType(), True
    )
])


# Customers schema

CUSTOMERS_SCHEMA = StructType([

    StructField("customer_id", StringType(), True),

    StructField(
        "customer_unique_id",
        StringType(), True
    ),

    StructField(
        "customer_zip_code_prefix",
        StringType(), True
    ),

    StructField("customer_city", StringType(), True),

    StructField("customer_state", StringType(), True)
])


# Order items schema

ORDER_ITEMS_SCHEMA = StructType([

    StructField("order_id", StringType(), True),

    StructField("order_item_id", IntegerType(), True),

    StructField("product_id", StringType(), True),

    StructField("seller_id", StringType(), True),

    StructField(
        "shipping_limit_date",
        TimestampType(), True
    ),

    StructField("price", DecimalType(14, 2), True),

    StructField(
        "freight_value",
        DecimalType(14, 2), True
    )
])


# Products schema

PRODUCTS_SCHEMA = StructType([

    StructField("product_id", StringType(), True),

    StructField(
        "product_category_name",
        StringType(), True
    ),

    StructField(
        "product_name_lenght",
        DoubleType(), True
    ),

    StructField(
        "product_description_lenght",
        DoubleType(), True
    ),

    StructField(
        "product_photos_qty",
        DoubleType(), True
    ),

    StructField(
        "product_weight_g",
        DoubleType(), True
    ),

    StructField(
        "product_length_cm",
        DoubleType(), True
    ),

    StructField(
        "product_height_cm",
        DoubleType(), True
    ),

    StructField(
        "product_width_cm",
        DoubleType(), True
    )
])


# Sellers schema

SELLERS_SCHEMA = StructType([

    StructField("seller_id", StringType(), True),

    StructField(
        "seller_zip_code_prefix",
        StringType(), True
    ),

    StructField("seller_city", StringType(), True),

    StructField("seller_state", StringType(), True)
])