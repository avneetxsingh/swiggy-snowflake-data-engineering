-- Read-only checks after running the numbered pipeline scripts.
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;

-- Counts for the supplied sample.
SELECT 'deliveries' AS entity, COUNT(*) AS record_count FROM CLEAN_SCH.DELIVERY
UNION ALL
SELECT 'orders', COUNT(*) FROM CLEAN_SCH.ORDERS
UNION ALL
SELECT 'order_items', COUNT(*) FROM CLEAN_SCH.ORDER_ITEM
UNION ALL
SELECT 'fact_rows', COUNT(*) FROM CONSUMPTION_SCH.ORDER_ITEM_FACT
UNION ALL
SELECT 'calendar_dates', COUNT(*) FROM CONSUMPTION_SCH.DATE_DIM;

SELECT COUNT(DISTINCT order_id) AS represented_orders,
       SUM(subtotal) AS fact_subtotal
FROM CONSUMPTION_SCH.ORDER_ITEM_FACT;

SELECT SUM(total_revenue) AS delivered_revenue,
       SUM(total_orders) AS delivered_orders
FROM CONSUMPTION_SCH.VW_YEARLY_REVENUE_KPIS;

-- Duplicate fact IDs; should return no rows.
SELECT order_item_id, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.ORDER_ITEM_FACT
GROUP BY order_item_id
HAVING COUNT(*) > 1;

-- Missing or duplicate current versions; should return no rows.
WITH current_versions AS (
    SELECT 'location' AS entity, location_id::STRING AS business_id
    FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM WHERE current_flag
    UNION ALL
    SELECT 'restaurant', restaurant_id::STRING
    FROM CONSUMPTION_SCH.RESTAURANT_DIM WHERE is_current
    UNION ALL
    SELECT 'customer', customer_id
    FROM CONSUMPTION_SCH.CUSTOMER_DIM WHERE is_current
    UNION ALL
    SELECT 'address', address_id::STRING
    FROM CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM WHERE is_current
    UNION ALL
    SELECT 'menu', menu_id::STRING
    FROM CONSUMPTION_SCH.MENU_DIM WHERE is_current
    UNION ALL
    SELECT 'agent', delivery_agent_id::STRING
    FROM CONSUMPTION_SCH.DELIVERY_AGENT_DIM WHERE is_current
), business_keys AS (
    SELECT 'location' AS entity, location_id::STRING AS business_id
    FROM CLEAN_SCH.RESTAURANT_LOCATION
    UNION ALL SELECT 'restaurant', restaurant_id::STRING FROM CLEAN_SCH.RESTAURANT
    UNION ALL SELECT 'customer', customer_id FROM CLEAN_SCH.CUSTOMER
    UNION ALL SELECT 'address', address_id::STRING FROM CLEAN_SCH.CUSTOMER_ADDRESS
    UNION ALL SELECT 'menu', menu_id::STRING FROM CLEAN_SCH.MENU
    UNION ALL SELECT 'agent', delivery_agent_id::STRING FROM CLEAN_SCH.DELIVERY_AGENT
)
SELECT B.entity, B.business_id, COUNT(V.business_id) AS current_versions
FROM business_keys B
LEFT JOIN current_versions V ON B.entity = V.entity AND B.business_id = V.business_id
GROUP BY B.entity, B.business_id
HAVING COUNT(V.business_id) <> 1;

-- All seven dimension references must resolve.
SELECT COUNT(*) AS missing_dimension_references
FROM CONSUMPTION_SCH.ORDER_ITEM_FACT F
LEFT JOIN CONSUMPTION_SCH.CUSTOMER_DIM C ON F.customer_dim_key = C.customer_hk
LEFT JOIN CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM A
    ON F.customer_address_dim_key = A.customer_address_hk
LEFT JOIN CONSUMPTION_SCH.RESTAURANT_DIM R ON F.restaurant_dim_key = R.restaurant_hk
LEFT JOIN CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM L
    ON F.restaurant_location_dim_key = L.restaurant_location_hk
LEFT JOIN CONSUMPTION_SCH.MENU_DIM M ON F.menu_dim_key = M.menu_dim_hk
LEFT JOIN CONSUMPTION_SCH.DELIVERY_AGENT_DIM G ON F.delivery_agent_dim_key = G.delivery_agent_hk
LEFT JOIN CONSUMPTION_SCH.DATE_DIM D ON F.order_date_dim_key = D.date_dim_hk
WHERE C.customer_hk IS NULL OR A.customer_address_hk IS NULL
   OR R.restaurant_hk IS NULL OR L.restaurant_location_hk IS NULL
   OR M.menu_dim_hk IS NULL OR G.delivery_agent_hk IS NULL OR D.date_dim_hk IS NULL;

-- All streams should be empty after the final fact merge.
SELECT 'raw_location' AS stream_name, COUNT(*) AS pending_records FROM STAGE_SCH.LOCATION_STM
UNION ALL SELECT 'clean_location', COUNT(*) FROM CLEAN_SCH.RESTAURANT_LOCATION_STM
UNION ALL SELECT 'raw_restaurant', COUNT(*) FROM STAGE_SCH.RESTAURANT_STM
UNION ALL SELECT 'clean_restaurant', COUNT(*) FROM CLEAN_SCH.RESTAURANT_STM
UNION ALL SELECT 'raw_customer', COUNT(*) FROM STAGE_SCH.CUSTOMER_STM
UNION ALL SELECT 'clean_customer', COUNT(*) FROM CLEAN_SCH.CUSTOMER_STM
UNION ALL SELECT 'raw_address', COUNT(*) FROM STAGE_SCH.CUSTOMERADDRESS_STM
UNION ALL SELECT 'clean_address', COUNT(*) FROM CLEAN_SCH.CUSTOMER_ADDRESS_STM
UNION ALL SELECT 'raw_menu', COUNT(*) FROM STAGE_SCH.MENU_STM
UNION ALL SELECT 'clean_menu', COUNT(*) FROM CLEAN_SCH.MENU_STM
UNION ALL SELECT 'raw_agent', COUNT(*) FROM STAGE_SCH.DELIVERYAGENT_STM
UNION ALL SELECT 'clean_agent', COUNT(*) FROM CLEAN_SCH.DELIVERY_AGENT_STM
UNION ALL SELECT 'raw_delivery', COUNT(*) FROM STAGE_SCH.DELIVERY_STM
UNION ALL SELECT 'clean_delivery', COUNT(*) FROM CLEAN_SCH.DELIVERY_STM
UNION ALL SELECT 'raw_orders', COUNT(*) FROM STAGE_SCH.ORDERS_STM
UNION ALL SELECT 'clean_orders', COUNT(*) FROM CLEAN_SCH.ORDERS_STM
UNION ALL SELECT 'raw_items', COUNT(*) FROM STAGE_SCH.ORDERITEM_STM
UNION ALL SELECT 'clean_items', COUNT(*) FROM CLEAN_SCH.ORDER_ITEM_STM;

-- Known source limitation: item 39, order 17, subtotal 134.
SELECT I.order_item_id, I.order_id_fk, I.subtotal
FROM CLEAN_SCH.ORDER_ITEM I
LEFT JOIN CLEAN_SCH.ORDERS O ON I.order_id_fk = O.order_id
WHERE O.order_id IS NULL;

-- Known source limitation: ten item/menu restaurant mismatches.
SELECT COUNT(*) AS menu_restaurant_mismatches
FROM CLEAN_SCH.ORDER_ITEM I
JOIN CLEAN_SCH.ORDERS O ON I.order_id_fk = O.order_id
JOIN CLEAN_SCH.MENU M ON I.menu_id_fk = M.menu_id
WHERE O.restaurant_id_fk <> M.restaurant_id_fk;
