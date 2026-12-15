\timing on
\pset pager off

\echo === Filtered POS Sales ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(net_sales), 0)
FROM serving.agg_pos_sales_daily
WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
AND region = 'National Capital Region'
AND store_format = 'MART';


\echo === Filtered Online Sales ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT COALESCE(SUM(net_sales), 0)
FROM serving.agg_online_sales_daily
WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
AND region = 'National Capital Region'
AND store_format = 'MART';


\echo === Filtered Delivery Rate ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    SUM(on_time_deliveries)::NUMERIC /
    NULLIF(SUM(evaluated_deliveries), 0)
FROM serving.agg_fulfillment_daily
WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
AND region = 'National Capital Region'
AND store_format = 'MART';


\echo === Filtered Stockout Rate ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    SUM(stockout_observations)::NUMERIC /
    NULLIF(SUM(inventory_observations), 0)
FROM serving.agg_inventory_weekly
WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
AND region = 'National Capital Region'
AND store_format = 'MART';


\echo === Filtered Channel Drill-Across ===

EXPLAIN (ANALYZE, BUFFERS)
SELECT
    DATE_TRUNC('month', business_date)::DATE AS month,
    SUM(pos_sales) AS pos_merchandise_sales,
    SUM(online_sales) AS online_merchandise_sales
FROM serving.v_channel_comparison
WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
AND region = 'National Capital Region'
AND store_format = 'MART'
GROUP BY 1
ORDER BY 1;


\echo === Filtered SCD Historical Analysis ===

EXPLAIN (ANALYZE, BUFFERS)
WITH filtered_sales AS (
    SELECT
        store_format,
        current_store_format,
        net_sales
    FROM serving.agg_store_format_history
    WHERE business_date BETWEEN '2025-01-01' AND '2025-01-31'
    AND region = 'National Capital Region'
    AND store_format = 'MART'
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