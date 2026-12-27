
-- ==========================================
-- AI-Powered Data Engineering Project
-- Data Warehouse Schema Creation
-- ==========================================

-- 1. Create database schemas

CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS warehouse;

CREATE SCHEMA IF NOT EXISTS analytics;


-- 2. Create customer dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_customers (

    customer_key BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    customer_id VARCHAR(32) NOT NULL UNIQUE,

    customer_unique_id VARCHAR(32) NOT NULL,

    customer_zip_code_prefix VARCHAR(5),

    customer_city VARCHAR(100),

    customer_state VARCHAR(2)

);


-- 3. Create product dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_products (

    product_key BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    product_id VARCHAR(32) NOT NULL UNIQUE,

    product_category_name VARCHAR(100),

    product_category_name_english VARCHAR(100),

    product_weight_g NUMERIC(12,2),

    product_length_cm NUMERIC(10,2),

    product_height_cm NUMERIC(10,2),

    product_width_cm NUMERIC(10,2)

);


-- 4. Create seller dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_sellers (

    seller_key BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    seller_id VARCHAR(32) NOT NULL UNIQUE,

    seller_zip_code_prefix VARCHAR(5),

    seller_city VARCHAR(100),

    seller_state VARCHAR(2)

);


-- 5. Create date dimension

CREATE TABLE IF NOT EXISTS warehouse.dim_date (

    date_key INTEGER PRIMARY KEY,

    full_date DATE NOT NULL UNIQUE,

    year INTEGER NOT NULL,

    quarter INTEGER NOT NULL,

    month INTEGER NOT NULL,

    month_name VARCHAR(15),

    day INTEGER NOT NULL,

    day_name VARCHAR(15),

    is_weekend BOOLEAN NOT NULL

);
