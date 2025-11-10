-- Create database schemas for Wildberries Analytics DWH
-- Order of execution: 00_schemas.sql -> 10_raw_tables.sql -> 15_stage_tables.sql -> 20_stage_views.sql -> 30_mart_tables.sql

-- Raw layer: Store original API data as JSON
CREATE SCHEMA IF NOT EXISTS raw;

-- Stage layer: Cleaned and structured data
CREATE SCHEMA IF NOT EXISTS stage;

-- Mart layer: Aggregated data for analytics and reporting
CREATE SCHEMA IF NOT EXISTS mart;

-- Grant permissions for airflow user
GRANT ALL PRIVILEGES ON SCHEMA raw TO airflow;
GRANT ALL PRIVILEGES ON SCHEMA stage TO airflow;
GRANT ALL PRIVILEGES ON SCHEMA mart TO airflow;

-- Grant permissions on future tables
ALTER DEFAULT PRIVILEGES IN SCHEMA raw GRANT ALL ON TABLES TO airflow;
ALTER DEFAULT PRIVILEGES IN SCHEMA stage GRANT ALL ON TABLES TO airflow;
ALTER DEFAULT PRIVILEGES IN SCHEMA mart GRANT ALL ON TABLES TO airflow;
