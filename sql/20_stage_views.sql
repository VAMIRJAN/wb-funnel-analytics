-- Stage layer views for complex queries and business logic
-- These views provide convenient access to cleaned data with additional calculations

-- Sales performance view
CREATE OR REPLACE VIEW stage.sales_performance AS
SELECT
    sale_ts::date AS sale_date,
    nm_id,
    supplier_article,
    warehouse_name,
    SUM(quantity) AS total_quantity,
    SUM(total_price) AS total_revenue,
    SUM(for_pay) AS total_payout,
    COUNT(*) AS transaction_count,
    AVG(total_price) AS avg_order_value
FROM stage.sales_cleaned
GROUP BY sale_ts::date, nm_id, supplier_article, warehouse_name;

-- Stock levels view
CREATE OR REPLACE VIEW stage.stock_levels AS
SELECT
    report_date,
    nm_id,
    supplier_article,
    warehouse_name,
    quantity_full,
    quantity_not_in_orders,
    quantity_in_orders,
    ROUND(
        CASE
            WHEN quantity_full > 0
            THEN (quantity_in_orders::decimal / quantity_full) * 100
            ELSE 0
        END, 2
    ) AS stock_utilization_percent
FROM stage.stocks_cleaned;

-- Order analysis view
CREATE OR REPLACE VIEW stage.order_analysis AS
SELECT
    order_ts::date AS order_date,
    nm_id,
    supplier_article,
    warehouse_name,
    SUM(quantity) AS total_quantity,
    SUM(total_price) AS total_order_value,
    SUM(total_price * discount_percent / 100) AS total_discount_amount,
    COUNT(*) AS order_count,
    AVG(discount_percent) AS avg_discount_percent,
    COUNT(CASE WHEN is_cancel THEN 1 END) AS cancelled_orders
FROM stage.orders_cleaned
GROUP BY order_ts::date, nm_id, supplier_article, warehouse_name;

-- Return analysis view
CREATE OR REPLACE VIEW stage.return_analysis AS
SELECT
    return_ts::date AS return_date,
    nm_id,
    supplier_article,
    warehouse_name,
    return_reason,
    SUM(quantity) AS total_returned_quantity,
    SUM(total_price) AS total_return_value,
    SUM(sale_price) AS total_sale_value,
    COUNT(*) AS return_count,
    ROUND(
        CASE
            WHEN SUM(sale_price) > 0
            THEN (SUM(total_price) / SUM(sale_price)) * 100
            ELSE 0
        END, 2
    ) AS return_rate_percent
FROM stage.returns_cleaned
GROUP BY return_ts::date, nm_id, supplier_article, warehouse_name, return_reason;

-- Funnel conversion view
CREATE OR REPLACE VIEW stage.funnel_conversion AS
SELECT
    report_date,
    nm_id,
    views,
    cart_adds,
    orders,
    buyouts,
    ROUND(
        CASE
            WHEN views > 0
            THEN (cart_adds::decimal / views) * 100
            ELSE 0
        END, 2
    ) AS cart_conversion_percent,
    ROUND(
        CASE
            WHEN cart_adds > 0
            THEN (orders::decimal / cart_adds) * 100
            ELSE 0
        END, 2
    ) AS order_conversion_percent,
    ROUND(
        CASE
            WHEN orders > 0
            THEN (buyouts::decimal / orders) * 100
            ELSE 0
        END, 2
    ) AS buyout_conversion_percent
FROM stage.funnel_daily;

-- Add comments
COMMENT ON VIEW stage.sales_performance IS 'Aggregated sales metrics by product and warehouse';
COMMENT ON VIEW stage.stock_levels IS 'Stock levels with utilization calculations';
COMMENT ON VIEW stage.order_analysis IS 'Order analysis with discounts and cancellations';
COMMENT ON VIEW stage.return_analysis IS 'Return analysis by reason and financial impact';
COMMENT ON VIEW stage.funnel_conversion IS 'Funnel metrics with conversion rates';
