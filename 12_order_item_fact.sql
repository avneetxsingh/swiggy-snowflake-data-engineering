-- Order-item fact
-- Grain: one row per order item. Dimension keys identify the versions used at load time.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA CONSUMPTION_SCH;

CREATE TABLE IF NOT EXISTS ORDER_ITEM_FACT (
    order_item_fact_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    order_item_id NUMBER NOT NULL UNIQUE,
    order_id NUMBER NOT NULL,
    customer_dim_key NUMBER,
    customer_address_dim_key NUMBER,
    restaurant_dim_key NUMBER,
    restaurant_location_dim_key NUMBER,
    menu_dim_key NUMBER,
    delivery_agent_dim_key NUMBER,
    order_date_dim_key NUMBER,
    quantity NUMBER(10,2),
    price NUMBER(10,2),
    subtotal NUMBER(10,2),
    delivery_status STRING,
    estimated_time STRING,
    CONSTRAINT fk_fact_customer FOREIGN KEY (customer_dim_key)
        REFERENCES CUSTOMER_DIM(customer_hk),
    CONSTRAINT fk_fact_customer_address FOREIGN KEY (customer_address_dim_key)
        REFERENCES CUSTOMER_ADDRESS_DIM(customer_address_hk),
    CONSTRAINT fk_fact_restaurant FOREIGN KEY (restaurant_dim_key)
        REFERENCES RESTAURANT_DIM(restaurant_hk),
    CONSTRAINT fk_fact_location FOREIGN KEY (restaurant_location_dim_key)
        REFERENCES RESTAURANT_LOCATION_DIM(restaurant_location_hk),
    CONSTRAINT fk_fact_menu FOREIGN KEY (menu_dim_key)
        REFERENCES MENU_DIM(menu_dim_hk),
    CONSTRAINT fk_fact_delivery_agent FOREIGN KEY (delivery_agent_dim_key)
        REFERENCES DELIVERY_AGENT_DIM(delivery_agent_hk),
    CONSTRAINT fk_fact_date FOREIGN KEY (order_date_dim_key)
        REFERENCES DATE_DIM(date_dim_hk)
);

-- Changes in any of these three streams can affect an order's fact rows.
-- Join the full clean tables so related rows need not arrive in the same batch.
MERGE INTO ORDER_ITEM_FACT AS T
USING (
    WITH affected_orders AS (
        SELECT order_id FROM CLEAN_SCH.ORDERS_STM
        UNION
        SELECT order_id_fk FROM CLEAN_SCH.DELIVERY_STM
        UNION
        SELECT order_id_fk FROM CLEAN_SCH.ORDER_ITEM_STM
    )
    SELECT I.order_item_id,
           O.order_id,
           C.customer_hk AS customer_dim_key,
           A.customer_address_hk AS customer_address_dim_key,
           R.restaurant_hk AS restaurant_dim_key,
           L.restaurant_location_hk AS restaurant_location_dim_key,
           M.menu_dim_hk AS menu_dim_key,
           G.delivery_agent_hk AS delivery_agent_dim_key,
           D.date_dim_hk AS order_date_dim_key,
           I.quantity, I.price, I.subtotal,
           V.delivery_status, V.estimated_time
    FROM affected_orders X
    JOIN CLEAN_SCH.ORDERS O ON X.order_id = O.order_id
    JOIN CLEAN_SCH.ORDER_ITEM I ON O.order_id = I.order_id_fk
    JOIN CLEAN_SCH.DELIVERY V ON O.order_id = V.order_id_fk
    JOIN CUSTOMER_DIM C
        ON O.customer_id_fk::STRING = C.customer_id AND C.is_current = TRUE
    JOIN CUSTOMER_ADDRESS_DIM A
        ON V.customer_address_id_fk = A.address_id AND A.is_current = TRUE
    JOIN RESTAURANT_DIM R
        ON O.restaurant_id_fk = R.restaurant_id AND R.is_current = TRUE
    JOIN RESTAURANT_LOCATION_DIM L
        ON R.location_id_fk = L.location_id AND L.current_flag = TRUE
    JOIN MENU_DIM M
        ON I.menu_id_fk = M.menu_id AND M.is_current = TRUE
    JOIN DELIVERY_AGENT_DIM G
        ON V.delivery_agent_id_fk = G.delivery_agent_id AND G.is_current = TRUE
    JOIN DATE_DIM D ON O.order_date::DATE = D.calendar_date
) AS S
ON T.order_item_id = S.order_item_id
WHEN MATCHED THEN UPDATE SET
    T.order_id = S.order_id,
    T.customer_dim_key = S.customer_dim_key,
    T.customer_address_dim_key = S.customer_address_dim_key,
    T.restaurant_dim_key = S.restaurant_dim_key,
    T.restaurant_location_dim_key = S.restaurant_location_dim_key,
    T.menu_dim_key = S.menu_dim_key,
    T.delivery_agent_dim_key = S.delivery_agent_dim_key,
    T.order_date_dim_key = S.order_date_dim_key,
    T.quantity = S.quantity,
    T.price = S.price,
    T.subtotal = S.subtotal,
    T.delivery_status = S.delivery_status,
    T.estimated_time = S.estimated_time
WHEN NOT MATCHED THEN INSERT (
    order_item_id, order_id, customer_dim_key, customer_address_dim_key,
    restaurant_dim_key, restaurant_location_dim_key, menu_dim_key,
    delivery_agent_dim_key, order_date_dim_key,
    quantity, price, subtotal, delivery_status, estimated_time
)
VALUES (
    S.order_item_id, S.order_id, S.customer_dim_key, S.customer_address_dim_key,
    S.restaurant_dim_key, S.restaurant_location_dim_key, S.menu_dim_key,
    S.delivery_agent_dim_key, S.order_date_dim_key,
    S.quantity, S.price, S.subtotal, S.delivery_status, S.estimated_time
);
COMMIT;

-- Duplicate fact rows; expect no rows.
SELECT order_item_id, COUNT(*) AS record_count
FROM ORDER_ITEM_FACT
GROUP BY order_item_id
HAVING COUNT(*) > 1;

-- Source rows excluded by the joins remain in the clean layer.
-- In the supplied sample, item 39 refers to missing order 17.
SELECT I.order_item_id, I.order_id_fk, I.subtotal
FROM CLEAN_SCH.ORDER_ITEM I
LEFT JOIN ORDER_ITEM_FACT F ON I.order_item_id = F.order_item_id
WHERE F.order_item_id IS NULL;

SELECT COUNT(*) AS fact_rows, COUNT(DISTINCT order_id) AS orders,
       SUM(subtotal) AS total_item_value
FROM ORDER_ITEM_FACT;

SELECT COUNT(*) AS pending_orders FROM CLEAN_SCH.ORDERS_STM;
SELECT COUNT(*) AS pending_deliveries FROM CLEAN_SCH.DELIVERY_STM;
SELECT COUNT(*) AS pending_items FROM CLEAN_SCH.ORDER_ITEM_STM;

-- These sample items link to a menu owned by a different restaurant.
-- Report the source inconsistency without changing the supplied data.
SELECT I.order_item_id, O.restaurant_id_fk AS order_restaurant,
       M.restaurant_id_fk AS menu_restaurant
FROM CLEAN_SCH.ORDER_ITEM I
JOIN CLEAN_SCH.ORDERS O ON I.order_id_fk = O.order_id
JOIN CLEAN_SCH.MENU M ON I.menu_id_fk = M.menu_id
WHERE O.restaurant_id_fk <> M.restaurant_id_fk;
