-- Raw layer tables for storing original API data as JSONB
-- These tables maintain audit trail and allow reprocessing

-- Sales raw data
CREATE TABLE IF NOT EXISTS raw.sales_raw (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE
);

-- Create unique constraint on payload hash to prevent exact duplicates
CREATE UNIQUE INDEX IF NOT EXISTS idx_sales_raw_payload_hash
ON raw.sales_raw (md5(payload::text));

-- Create index on date field in JSON for efficient querying
CREATE INDEX IF NOT EXISTS idx_sales_raw_date
ON raw.sales_raw ((payload->>'date'));

-- Stocks raw data
CREATE TABLE IF NOT EXISTS raw.stocks_raw (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_stocks_raw_payload_hash
ON raw.stocks_raw (md5(payload::text));

CREATE INDEX IF NOT EXISTS idx_stocks_raw_date
ON raw.stocks_raw ((payload->>'date'));

-- Orders raw data
CREATE TABLE IF NOT EXISTS raw.orders_raw (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_orders_raw_payload_hash
ON raw.orders_raw (md5(payload::text));

CREATE INDEX IF NOT EXISTS idx_orders_raw_date
ON raw.orders_raw ((payload->>'date'));

-- Returns raw data
CREATE TABLE IF NOT EXISTS raw.returns_raw (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_returns_raw_payload_hash
ON raw.returns_raw (md5(payload::text));

CREATE INDEX IF NOT EXISTS idx_returns_raw_date
ON raw.returns_raw ((payload->>'date'));

-- Funnel raw data
CREATE TABLE IF NOT EXISTS raw.funnel_raw (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    processed_at TIMESTAMP WITH TIME ZONE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_funnel_raw_payload_hash
ON raw.funnel_raw (md5(payload::text));

CREATE INDEX IF NOT EXISTS idx_funnel_raw_date
ON raw.funnel_raw ((payload->>'date'));

-- Add comments
COMMENT ON TABLE raw.sales_raw IS 'Raw sales data from WB API stored as JSONB';
COMMENT ON TABLE raw.stocks_raw IS 'Raw stocks data from WB API stored as JSONB';
COMMENT ON TABLE raw.orders_raw IS 'Raw orders data from WB API stored as JSONB';
COMMENT ON TABLE raw.returns_raw IS 'Raw returns data from WB API stored as JSONB';
COMMENT ON TABLE raw.funnel_raw IS 'Raw funnel data from WB API stored as JSONB';
