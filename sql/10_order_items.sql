-- Order items
-- Clean stream changes are consumed by the order-item fact merge.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.ORDERITEM (
    orderitemid TEXT,
    orderid TEXT,
    menuid TEXT,
    quantity TEXT,
    price TEXT,
    subtotal TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.ORDERITEM_STM
    ON TABLE STAGE_SCH.ORDERITEM
    APPEND_ONLY = TRUE;

-- Latest transaction details
CREATE TABLE IF NOT EXISTS CLEAN_SCH.ORDER_ITEM (
    order_item_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    order_item_id NUMBER NOT NULL,
    order_id_fk NUMBER NOT NULL,
    menu_id_fk NUMBER NOT NULL,
    quantity NUMBER(10,2),
    price NUMBER(10,2),
    subtotal NUMBER(10,2),
    created_dt TIMESTAMP_NTZ,
    modified_dt TIMESTAMP_NTZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.ORDER_ITEM_STM
    ON TABLE CLEAN_SCH.ORDER_ITEM;

-- Initial load

COPY INTO STAGE_SCH.ORDERITEM (
    orderitemid, orderid, menuid, quantity, price, subtotal, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/order_item/order-Item-initial.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDER_ITEM AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderitemid) AS order_item_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(menuid) AS menu_id_fk,
        TRY_TO_DECIMAL(quantity, 10, 2) AS quantity,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        TRY_TO_DECIMAL(subtotal, 10, 2) AS subtotal,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERITEM_STM
) AS S
ON T.order_item_id = S.order_item_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.menu_id_fk IS DISTINCT FROM S.menu_id_fk
    OR T.quantity IS DISTINCT FROM S.quantity
    OR T.price IS DISTINCT FROM S.price
    OR T.subtotal IS DISTINCT FROM S.subtotal
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.menu_id_fk = S.menu_id_fk,
    T.quantity = S.quantity,
    T.price = S.price,
    T.subtotal = S.subtotal,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_item_id, order_id_fk, menu_id_fk, quantity, price, subtotal, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_item_id, S.order_id_fk, S.menu_id_fk, S.quantity, S.price, S.subtotal, S.created_dt,
    S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 1

COPY INTO STAGE_SCH.ORDERITEM (
    orderitemid, orderid, menuid, quantity, price, subtotal, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/order_item/day-01-order-item.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDER_ITEM AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderitemid) AS order_item_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(menuid) AS menu_id_fk,
        TRY_TO_DECIMAL(quantity, 10, 2) AS quantity,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        TRY_TO_DECIMAL(subtotal, 10, 2) AS subtotal,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERITEM_STM
) AS S
ON T.order_item_id = S.order_item_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.menu_id_fk IS DISTINCT FROM S.menu_id_fk
    OR T.quantity IS DISTINCT FROM S.quantity
    OR T.price IS DISTINCT FROM S.price
    OR T.subtotal IS DISTINCT FROM S.subtotal
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.menu_id_fk = S.menu_id_fk,
    T.quantity = S.quantity,
    T.price = S.price,
    T.subtotal = S.subtotal,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_item_id, order_id_fk, menu_id_fk, quantity, price, subtotal, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_item_id, S.order_id_fk, S.menu_id_fk, S.quantity, S.price, S.subtotal, S.created_dt,
    S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 2

COPY INTO STAGE_SCH.ORDERITEM (
    orderitemid, orderid, menuid, quantity, price, subtotal, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/order_item/day-02-order-item.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDER_ITEM AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderitemid) AS order_item_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(menuid) AS menu_id_fk,
        TRY_TO_DECIMAL(quantity, 10, 2) AS quantity,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        TRY_TO_DECIMAL(subtotal, 10, 2) AS subtotal,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERITEM_STM
) AS S
ON T.order_item_id = S.order_item_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.menu_id_fk IS DISTINCT FROM S.menu_id_fk
    OR T.quantity IS DISTINCT FROM S.quantity
    OR T.price IS DISTINCT FROM S.price
    OR T.subtotal IS DISTINCT FROM S.subtotal
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.menu_id_fk = S.menu_id_fk,
    T.quantity = S.quantity,
    T.price = S.price,
    T.subtotal = S.subtotal,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_item_id, order_id_fk, menu_id_fk, quantity, price, subtotal, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_item_id, S.order_id_fk, S.menu_id_fk, S.quantity, S.price, S.subtotal, S.created_dt,
    S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT order_item_id, COUNT(*) AS record_count
FROM CLEAN_SCH.ORDER_ITEM
GROUP BY order_item_id
HAVING COUNT(*) > 1;

SELECT COUNT(*) AS clean_records FROM CLEAN_SCH.ORDER_ITEM;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.ORDERITEM_STM;

-- Clean changes remain pending until the fact merge runs.

SELECT COUNT(*) AS pending_fact_changes FROM CLEAN_SCH.ORDER_ITEM_STM;

-- Keep items with missing orders in the clean layer for review.
SELECT I.order_item_id, I.order_id_fk, I.subtotal
FROM CLEAN_SCH.ORDER_ITEM I
LEFT JOIN CLEAN_SCH.ORDERS O ON I.order_id_fk = O.order_id
WHERE O.order_id IS NULL;
