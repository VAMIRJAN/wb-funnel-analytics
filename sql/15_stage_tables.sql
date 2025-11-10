-- Stage layer tables for cleaned and structured data
-- These tables contain normalized data ready for business logic

-- Sales cleaned data
CREATE TABLE IF NOT EXISTS stage.sales_cleaned (
    sale_ts TIMESTAMP WITH TIME ZONE NOT NULL,
    supplier_article VARCHAR(255) NOT NULL,
    barcode VARCHAR(255) NOT NULL,
    nm_id INTEGER NOT NULL,
    warehouse_name VARCHAR(255) NOT NULL,
    quantity INTEGER NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    for_pay DECIMAL(10,2) NOT NULL,

    -- Metadata
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (sale_ts, nm_id, warehouse_name, supplier_article)
);

-- Indexes for performance
CREATE INDEX IF NOT EXISTS idx_sales_cleaned_sale_ts ON stage.sales_cleaned (sale_ts);
CREATE INDEX IF NOT EXISTS idx_sales_cleaned_nm_id ON stage.sales_cleaned (nm_id);
CREATE INDEX IF NOT EXISTS idx_sales_cleaned_warehouse ON stage.sales_cleaned (warehouse_name);

-- Stocks cleaned data
CREATE TABLE IF NOT EXISTS stage.stocks_cleaned (
    report_date DATE NOT NULL,
    supplier_article VARCHAR(255) NOT NULL,
    barcode VARCHAR(255) NOT NULL,
    nm_id INTEGER NOT NULL,
    warehouse_name VARCHAR(255) NOT NULL,
    quantity_full INTEGER NOT NULL,
    quantity_not_in_orders INTEGER NOT NULL,
    quantity_in_orders INTEGER NOT NULL,

    -- Metadata
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (report_date, nm_id, warehouse_name, supplier_article)
);

CREATE INDEX IF NOT EXISTS idx_stocks_cleaned_date ON stage.stocks_cleaned (report_date);
CREATE INDEX IF NOT EXISTS idx_stocks_cleaned_nm_id ON stage.stocks_cleaned (nm_id);
CREATE INDEX IF NOT EXISTS idx_stocks_cleaned_warehouse ON stage.stocks_cleaned (warehouse_name);

-- Orders cleaned data
CREATE TABLE IF NOT EXISTS stage.orders_cleaned (
    order_ts TIMESTAMP WITH TIME ZONE NOT NULL,
    supplier_article VARCHAR(255) NOT NULL,
    barcode VARCHAR(255) NOT NULL,
    nm_id INTEGER NOT NULL,
    warehouse_name VARCHAR(255) NOT NULL,
    quantity INTEGER NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    discount_percent DECIMAL(5,2) DEFAULT 0,
    is_cancel BOOLEAN NOT NULL DEFAULT FALSE,

    -- Metadata
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (order_ts, nm_id, warehouse_name, supplier_article)
);

CREATE INDEX IF NOT EXISTS idx_orders_cleaned_order_ts ON stage.orders_cleaned (order_ts);
CREATE INDEX IF NOT EXISTS idx_orders_cleaned_nm_id ON stage.orders_cleaned (nm_id);
CREATE INDEX IF NOT EXISTS idx_orders_cleaned_warehouse ON stage.orders_cleaned (warehouse_name);

-- Returns cleaned data
CREATE TABLE IF NOT EXISTS stage.returns_cleaned (
    return_ts TIMESTAMP WITH TIME ZONE NOT NULL,
    supplier_article VARCHAR(255) NOT NULL,
    barcode VARCHAR(255) NOT NULL,
    nm_id INTEGER NOT NULL,
    warehouse_name VARCHAR(255) NOT NULL,
    quantity INTEGER NOT NULL,
    total_price DECIMAL(10,2) NOT NULL,
    sale_price DECIMAL(10,2) NOT NULL,
    return_reason VARCHAR(500),

    -- Metadata
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (return_ts, nm_id, warehouse_name, supplier_article)
);

CREATE INDEX IF NOT EXISTS idx_returns_cleaned_return_ts ON stage.returns_cleaned (return_ts);
CREATE INDEX IF NOT EXISTS idx_returns_cleaned_nm_id ON stage.returns_cleaned (nm_id);
CREATE INDEX IF NOT EXISTS idx_returns_cleaned_warehouse ON stage.returns_cleaned (warehouse_name);

-- Funnel daily data
CREATE TABLE IF NOT EXISTS stage.funnel_daily (
    report_date DATE NOT NULL,
    nm_id INTEGER NOT NULL,
    views INTEGER NOT NULL DEFAULT 0,
    cart_adds INTEGER NOT NULL DEFAULT 0,
    orders INTEGER NOT NULL DEFAULT 0,
    buyouts INTEGER NOT NULL DEFAULT 0,

    -- Metadata
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),

    PRIMARY KEY (report_date, nm_id)
);

CREATE INDEX IF NOT EXISTS idx_funnel_daily_date ON stage.funnel_daily (report_date);
CREATE INDEX IF NOT EXISTS idx_funnel_daily_nm_id ON stage.funnel_daily (nm_id);

-- Add comments
COMMENT ON TABLE stage.sales_cleaned IS 'Cleaned sales data with proper data types and constraints';
COMMENT ON TABLE stage.stocks_cleaned IS 'Cleaned stocks data with inventory levels';
COMMENT ON TABLE stage.orders_cleaned IS 'Cleaned orders data with order details';
COMMENT ON TABLE stage.returns_cleaned IS 'Cleaned returns data with return reasons';
COMMENT ON TABLE stage.funnel_daily IS 'Daily funnel metrics: views, cart, orders, buyouts';
