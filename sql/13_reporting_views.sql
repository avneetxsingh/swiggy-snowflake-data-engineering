-- Revenue views
-- Aggregate item lines into orders before calculating the largest order.
-- Time-based KPIs include delivered orders only.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA CONSUMPTION_SCH;

CREATE OR REPLACE VIEW vw_yearly_revenue_kpis AS
WITH per_order AS (
    SELECT D.year AS year,
           F.order_id,
           SUM(F.subtotal) AS order_value,
           COUNT(*) AS item_lines
    FROM ORDER_ITEM_FACT F
    JOIN DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
    WHERE F.delivery_status = 'Delivered'
    GROUP BY D.year, F.order_id
)
SELECT year,
       SUM(order_value) AS total_revenue,
       COUNT(*) AS total_orders,
       ROUND(SUM(order_value) / NULLIF(COUNT(*), 0), 2) AS avg_revenue_per_order,
       ROUND(SUM(order_value) / NULLIF(SUM(item_lines), 0), 2) AS avg_revenue_per_item,
       MAX(order_value) AS max_order_value
FROM per_order
GROUP BY year;

CREATE OR REPLACE VIEW vw_monthly_revenue_kpis AS
WITH per_order AS (
    SELECT D.year AS year,
           D.month AS month,
           F.order_id,
           SUM(F.subtotal) AS order_value,
           COUNT(*) AS item_lines
    FROM ORDER_ITEM_FACT F
    JOIN DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
    WHERE F.delivery_status = 'Delivered'
    GROUP BY D.year, D.month, F.order_id
)
SELECT year, month,
       SUM(order_value) AS total_revenue,
       COUNT(*) AS total_orders,
       ROUND(SUM(order_value) / NULLIF(COUNT(*), 0), 2) AS avg_revenue_per_order,
       ROUND(SUM(order_value) / NULLIF(SUM(item_lines), 0), 2) AS avg_revenue_per_item,
       MAX(order_value) AS max_order_value
FROM per_order
GROUP BY year, month;

CREATE OR REPLACE VIEW vw_daily_revenue_kpis AS
WITH per_order AS (
    SELECT D.year AS year,
           D.month AS month,
           D.day_of_the_month AS day,
           F.order_id,
           SUM(F.subtotal) AS order_value,
           COUNT(*) AS item_lines
    FROM ORDER_ITEM_FACT F
    JOIN DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
    WHERE F.delivery_status = 'Delivered'
    GROUP BY D.year, D.month, D.day_of_the_month, F.order_id
)
SELECT year, month, day,
       SUM(order_value) AS total_revenue,
       COUNT(*) AS total_orders,
       ROUND(SUM(order_value) / NULLIF(COUNT(*), 0), 2) AS avg_revenue_per_order,
       ROUND(SUM(order_value) / NULLIF(SUM(item_lines), 0), 2) AS avg_revenue_per_item,
       MAX(order_value) AS max_order_value
FROM per_order
GROUP BY year, month, day;

CREATE OR REPLACE VIEW vw_day_revenue_kpis AS
WITH per_order AS (
    SELECT D.year AS year,
           D.month AS month,
           D.day_name AS day_name,
           F.order_id,
           SUM(F.subtotal) AS order_value,
           COUNT(*) AS item_lines
    FROM ORDER_ITEM_FACT F
    JOIN DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
    WHERE F.delivery_status = 'Delivered'
    GROUP BY D.year, D.month, D.day_name, F.order_id
)
SELECT year, month, day_name,
       SUM(order_value) AS total_revenue,
       COUNT(*) AS total_orders,
       ROUND(SUM(order_value) / NULLIF(COUNT(*), 0), 2) AS avg_revenue_per_order,
       ROUND(SUM(order_value) / NULLIF(SUM(item_lines), 0), 2) AS avg_revenue_per_item,
       MAX(order_value) AS max_order_value
FROM per_order
GROUP BY year, month, day_name;

CREATE OR REPLACE VIEW vw_monthly_revenue_by_restaurant AS
WITH per_order AS (
    SELECT D.year AS year,
           D.month AS month,
           F.delivery_status AS delivery_status,
           R.name AS restaurant_name,
           F.order_id,
           SUM(F.subtotal) AS order_value,
           COUNT(*) AS item_lines
    FROM ORDER_ITEM_FACT F
    JOIN DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
    JOIN RESTAURANT_DIM R ON F.restaurant_dim_key = R.restaurant_hk
    GROUP BY D.year, D.month, F.delivery_status, R.name, F.order_id
)
SELECT year, month, delivery_status, restaurant_name,
       SUM(order_value) AS total_revenue,
       COUNT(*) AS total_orders,
       ROUND(SUM(order_value) / NULLIF(COUNT(*), 0), 2) AS avg_revenue_per_order,
       ROUND(SUM(order_value) / NULLIF(SUM(item_lines), 0), 2) AS avg_revenue_per_item,
       MAX(order_value) AS max_order_value
FROM per_order
GROUP BY year, month, delivery_status, restaurant_name;

-- Compare yearly totals to the fact table.
SELECT * FROM vw_yearly_revenue_kpis ORDER BY year;
