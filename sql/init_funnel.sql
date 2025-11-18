CREATE TABLE IF NOT EXISTS funnel_daily (
    date DATE PRIMARY KEY,
    total_orders INTEGER,
    total_revenue DECIMAL(15,2),
    avg_order_value DECIMAL(10,2),
    unique_products INTEGER, 
    total_quantity INTEGER,
    conversion_rate DECIMAL(5,4),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
