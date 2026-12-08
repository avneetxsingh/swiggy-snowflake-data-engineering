-- Orders
-- Clean stream changes are consumed by the order-item fact merge.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.ORDERS (
    orderid TEXT,
    customerid TEXT,
    restaurantid TEXT,
    orderdate TEXT,
    totalamount TEXT,
    status TEXT,
    paymentmethod TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.ORDERS_STM
    ON TABLE STAGE_SCH.ORDERS
    APPEND_ONLY = TRUE;

-- Latest transaction details
CREATE TABLE IF NOT EXISTS CLEAN_SCH.ORDERS (
    order_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    order_id NUMBER NOT NULL,
    customer_id_fk NUMBER NOT NULL,
    restaurant_id_fk NUMBER NOT NULL,
    order_date TIMESTAMP_NTZ,
    total_amount NUMBER(10,2),
    status STRING,
    payment_method STRING,
    created_dt TIMESTAMP_NTZ,
    modified_dt TIMESTAMP_NTZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.ORDERS_STM
    ON TABLE CLEAN_SCH.ORDERS;

-- Initial load

COPY INTO STAGE_SCH.ORDERS (
    orderid, customerid, restaurantid, orderdate, totalamount, status, paymentmethod, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/orders/orders-initial.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDERS AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderid) AS order_id,
        TRY_TO_NUMBER(customerid) AS customer_id_fk,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        TRY_TO_TIMESTAMP_NTZ(orderdate) AS order_date,
        TRY_TO_DECIMAL(totalamount, 10, 2) AS total_amount,
        status::STRING AS status,
        paymentmethod::STRING AS payment_method,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERS_STM
) AS S
ON T.order_id = S.order_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.order_date IS DISTINCT FROM S.order_date
    OR T.total_amount IS DISTINCT FROM S.total_amount
    OR T.status IS DISTINCT FROM S.status
    OR T.payment_method IS DISTINCT FROM S.payment_method
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.order_date = S.order_date,
    T.total_amount = S.total_amount,
    T.status = S.status,
    T.payment_method = S.payment_method,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id_fk, restaurant_id_fk, order_date, total_amount, status, payment_method,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_id, S.customer_id_fk, S.restaurant_id_fk, S.order_date, S.total_amount, S.status,
    S.payment_method, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 1

COPY INTO STAGE_SCH.ORDERS (
    orderid, customerid, restaurantid, orderdate, totalamount, status, paymentmethod, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/orders/day-01-orders.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDERS AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderid) AS order_id,
        TRY_TO_NUMBER(customerid) AS customer_id_fk,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        TRY_TO_TIMESTAMP_NTZ(orderdate) AS order_date,
        TRY_TO_DECIMAL(totalamount, 10, 2) AS total_amount,
        status::STRING AS status,
        paymentmethod::STRING AS payment_method,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERS_STM
) AS S
ON T.order_id = S.order_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.order_date IS DISTINCT FROM S.order_date
    OR T.total_amount IS DISTINCT FROM S.total_amount
    OR T.status IS DISTINCT FROM S.status
    OR T.payment_method IS DISTINCT FROM S.payment_method
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.order_date = S.order_date,
    T.total_amount = S.total_amount,
    T.status = S.status,
    T.payment_method = S.payment_method,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id_fk, restaurant_id_fk, order_date, total_amount, status, payment_method,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_id, S.customer_id_fk, S.restaurant_id_fk, S.order_date, S.total_amount, S.status,
    S.payment_method, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 2

COPY INTO STAGE_SCH.ORDERS (
    orderid, customerid, restaurantid, orderdate, totalamount, status, paymentmethod, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/orders/day-02-orders.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.ORDERS AS T
USING (
    SELECT
        TRY_TO_NUMBER(orderid) AS order_id,
        TRY_TO_NUMBER(customerid) AS customer_id_fk,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        TRY_TO_TIMESTAMP_NTZ(orderdate) AS order_date,
        TRY_TO_DECIMAL(totalamount, 10, 2) AS total_amount,
        status::STRING AS status,
        paymentmethod::STRING AS payment_method,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.ORDERS_STM
) AS S
ON T.order_id = S.order_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.order_date IS DISTINCT FROM S.order_date
    OR T.total_amount IS DISTINCT FROM S.total_amount
    OR T.status IS DISTINCT FROM S.status
    OR T.payment_method IS DISTINCT FROM S.payment_method
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.order_date = S.order_date,
    T.total_amount = S.total_amount,
    T.status = S.status,
    T.payment_method = S.payment_method,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id_fk, restaurant_id_fk, order_date, total_amount, status, payment_method,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.order_id, S.customer_id_fk, S.restaurant_id_fk, S.order_date, S.total_amount, S.status,
    S.payment_method, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT order_id, COUNT(*) AS record_count
FROM CLEAN_SCH.ORDERS
GROUP BY order_id
HAVING COUNT(*) > 1;

SELECT COUNT(*) AS clean_records FROM CLEAN_SCH.ORDERS;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.ORDERS_STM;

-- Clean changes remain pending until the fact merge runs.

SELECT COUNT(*) AS pending_fact_changes FROM CLEAN_SCH.ORDERS_STM;
