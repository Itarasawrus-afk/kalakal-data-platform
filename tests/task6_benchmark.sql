\timing on
\pset pager off

\echo === KPI 1: Net POS Sales ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(net_sales), 0)
FROM serving.agg_pos_sales_daily;


\echo === KPI 2: Completed Online Sales ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(net_sales), 0)
FROM serving.agg_online_sales_daily;


\echo === KPI 3: On-Time Delivery Rate ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    SUM(on_time_deliveries)::NUMERIC /
    NULLIF(SUM(evaluated_deliveries), 0)
FROM serving.agg_fulfillment_daily;


\echo === KPI 4: Stockout Rate ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    SUM(stockout_observations)::NUMERIC /
    NULLIF(SUM(inventory_observations), 0)
FROM serving.agg_inventory_weekly;


\echo === Q1: Monthly POS Sales ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    DATE_TRUNC('month', business_date)::DATE AS month,
    SUM(net_sales) AS net_pos_sales
FROM serving.agg_pos_sales_daily
GROUP BY 1
ORDER BY 1;


\echo === Q2: Merchandise Sales by Region and Format ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    region,
    store_format,
    COALESCE(SUM(merchandise_sales), 0)
        AS net_merchandise_sales
FROM serving.agg_pos_sales_daily
GROUP BY 1, 2
ORDER BY 3 DESC;


\echo === Q3: On-Time Delivery by Region ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    region,
    SUM(on_time_deliveries)::NUMERIC /
    NULLIF(SUM(evaluated_deliveries), 0)
        AS on_time_delivery_rate
FROM serving.agg_fulfillment_daily
GROUP BY region
HAVING SUM(evaluated_deliveries) > 0
ORDER BY 2 DESC;


\echo === Q4: Stockout Rate by Region ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    region,
    SUM(stockout_observations)::NUMERIC /
    NULLIF(SUM(inventory_observations), 0)
        AS stockout_rate
FROM serving.agg_inventory_weekly
GROUP BY region
HAVING SUM(inventory_observations) > 0
ORDER BY 2 DESC;


\echo === Q5: Channel Drill-Across ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    DATE_TRUNC('month', business_date)::DATE AS month,
    SUM(pos_sales) AS pos_merchandise_sales,
    SUM(online_sales) AS online_merchandise_sales
FROM serving.v_channel_comparison
GROUP BY 1
ORDER BY 1;


\echo === Q6: SCD Historical Analysis ===

EXPLAIN (ANALYZE, BUFFERS)
WITH filtered_sales AS (
    SELECT
        store_format,
        current_store_format,
        net_sales
    FROM serving.agg_store_format_history
),
historical AS (
    SELECT
        store_format AS format,
        SUM(net_sales) AS historical_sales
    FROM filtered_sales
    GROUP BY 1
),
current_classification AS (
    SELECT
        current_store_format AS format,
        SUM(net_sales) AS current_sales
    FROM filtered_sales
    GROUP BY 1
)
SELECT
    COALESCE(h.format, c.format) AS store_format,
    COALESCE(h.historical_sales, 0) AS as_it_was,
    COALESCE(c.current_sales, 0) AS as_it_is
FROM historical h
FULL OUTER JOIN current_classification c
    ON h.format = c.format
ORDER BY 1;