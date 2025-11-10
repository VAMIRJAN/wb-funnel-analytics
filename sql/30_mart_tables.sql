-- Mart layer tables for business analytics and reporting
-- These are the final aggregated tables used by BI tools like Metabase

-- Product dimension
CREATE TABLE IF NOT EXISTS mart.dim_product (
    product_key SERIAL PRIMARY KEY,
    nm_id INTEGER NOT NULL UNIQUE,
    supplier_article VARCHAR(255) NOT NULL,
    barcode VARCHAR(255),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Warehouse dimension
CREATE TABLE IF NOT EXISTS mart.dim_warehouse (
    warehouse_key SERIAL PRIMARY KEY,
    warehouse_name VARCHAR(255) NOT NULL UNIQUE,
    warehouse_type VARCHAR(50),
    region VARCHAR(100),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Date dimension (simplified)
CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key DATE PRIMARY KEY,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL,
    quarter INTEGER NOT NULL,
    week_of_year INTEGER NOT NULL,
    day_of_week INTEGER NOT NULL,
    day_name VARCHAR(10) NOT NULL,
    month_name VARCHAR(10) NOT NULL,
    is_weekend BOOLEAN NOT NULL,
    is_holiday BOOLEAN DEFAULT FALSE
);

-- Sales fact table
CREATE TABLE IF NOT EXISTS mart.fct_sales_daily (
    date_key DATE NOT NULL,
    product_key INTEGER NOT NULL REFERENCES mart.dim_product(product_key),
    warehouse_key INTEGER NOT NULL REFERENCES mart.dim_warehouse(warehouse_key),
    quantity INTEGER NOT NULL,
    revenue DECIMAL(12,2) NOT NULL,
    payout DECIMAL(12,2) NOT NULL,
    transaction_count INTEGER NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (date_key, product_key, warehouse_key)
);

-- Stock fact table
CREATE TABLE IF NOT EXISTS mart.fct_stock_daily (
    date_key DATE NOT NULL,
    product_key INTEGER NOT NULL REFERENCES mart.dim_product(product_key),
    warehouse_key INTEGER NOT NULL REFERENCES mart.dim_warehouse(warehouse_key),
    quantity_full INTEGER NOT NULL,
    quantity_available INTEGER NOT NULL,
    quantity_reserved INTEGER NOT NULL,
    utilization_percent DECIMAL(5,2) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (date_key, product_key, warehouse_key)
);

-- Orders fact table
CREATE TABLE IF NOT EXISTS mart.fct_orders_daily (
    date_key DATE NOT NULL,
    product_key INTEGER NOT NULL REFERENCES mart.dim_product(product_key),
    warehouse_key INTEGER NOT NULL REFERENCES mart.dim_warehouse(warehouse_key),
    order_quantity INTEGER NOT NULL,
    order_value DECIMAL(12,2) NOT NULL,
    discount_amount DECIMAL(12,2) NOT NULL,
    order_count INTEGER NOT NULL,
    cancelled_orders INTEGER NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (date_key, product_key, warehouse_key)
);

-- Returns fact table
CREATE TABLE IF NOT EXISTS mart.fct_returns_daily (
    date_key DATE NOT NULL,
    product_key INTEGER NOT NULL REFERENCES mart.dim_product(product_key),
    warehouse_key INTEGER NOT NULL REFERENCES mart.dim_warehouse(warehouse_key),
    return_quantity INTEGER NOT NULL,
    return_value DECIMAL(12,2) NOT NULL,
    return_count INTEGER NOT NULL,
    return_reason VARCHAR(500),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (date_key, product_key, warehouse_key, return_reason)
);

-- Funnel fact table
CREATE TABLE IF NOT EXISTS mart.fct_funnel_daily (
    date_key DATE NOT NULL,
    product_key INTEGER NOT NULL REFERENCES mart.dim_product(product_key),
    views INTEGER NOT NULL,
    cart_adds INTEGER NOT NULL,
    orders INTEGER NOT NULL,
    buyouts INTEGER NOT NULL,
    cart_conversion_rate DECIMAL(5,2) NOT NULL,
    order_conversion_rate DECIMAL(5,2) NOT NULL,
    buyout_conversion_rate DECIMAL(5,2) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (date_key, product_key)
);

-- Performance indexes
CREATE INDEX IF NOT EXISTS idx_fct_sales_date ON mart.fct_sales_daily (date_key);
CREATE INDEX IF NOT EXISTS idx_fct_sales_product ON mart.fct_sales_daily (product_key);
CREATE INDEX IF NOT EXISTS idx_fct_stock_date ON mart.fct_stock_daily (date_key);
CREATE INDEX IF NOT EXISTS idx_fct_orders_date ON mart.fct_orders_daily (date_key);
CREATE INDEX IF NOT EXISTS idx_fct_returns_date ON mart.fct_returns_daily (date_key);
CREATE INDEX IF NOT EXISTS idx_fct_funnel_date ON mart.fct_funnel_daily (date_key);

-- Add comments
COMMENT ON TABLE mart.dim_product IS 'Product dimension table';
COMMENT ON TABLE mart.dim_warehouse IS 'Warehouse dimension table';
COMMENT ON TABLE mart.dim_date IS 'Date dimension table for time-based analytics';
COMMENT ON TABLE mart.fct_sales_daily IS 'Daily sales facts for revenue and performance analysis';
COMMENT ON TABLE mart.fct_stock_daily IS 'Daily stock levels and utilization';
COMMENT ON TABLE mart.fct_orders_daily IS 'Daily order metrics with discounts';
COMMENT ON TABLE mart.fct_returns_daily IS 'Daily return metrics by reason';
COMMENT ON TABLE mart.fct_funnel_daily IS 'Daily funnel conversion metrics';
