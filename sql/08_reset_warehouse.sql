
-- Reset dimensional warehouse records.
-- Execute only inside the warehouse rebuild transaction.
-- Raw, staging, audit and serving schemas are preserved.

TRUNCATE TABLE
    warehouse.fact_pos_sales,
    warehouse.fact_online_sales,
    warehouse.fact_order_fulfillment,
    warehouse.fact_inventory_snapshot,
    warehouse.bridge_customer_card,
    warehouse.dim_date,
    warehouse.dim_store,
    warehouse.dim_product,
    warehouse.dim_customer,
    warehouse.dim_payment_method,
    warehouse.dim_rider,
    warehouse.dim_promotion,
    warehouse.dim_weather_event
RESTART IDENTITY RESTRICT;
