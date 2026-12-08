-- Delivery
-- Clean stream changes are consumed by the order-item fact merge.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.DELIVERY (
    deliveryid TEXT,
    orderid TEXT,
    deliveryagentid TEXT,
    deliverystatus TEXT,
    estimatedtime TEXT,
    addressid TEXT,
    deliverydate TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.DELIVERY_STM
    ON TABLE STAGE_SCH.DELIVERY
    APPEND_ONLY = TRUE;

-- Latest transaction details
CREATE TABLE IF NOT EXISTS CLEAN_SCH.DELIVERY (
    delivery_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    delivery_id NUMBER NOT NULL,
    order_id_fk NUMBER NOT NULL,
    delivery_agent_id_fk NUMBER NOT NULL,
    delivery_status STRING,
    estimated_time STRING,
    customer_address_id_fk NUMBER NOT NULL,
    delivery_date TIMESTAMP_NTZ,
    created_date TIMESTAMP_NTZ,
    modified_date TIMESTAMP_NTZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.DELIVERY_STM
    ON TABLE CLEAN_SCH.DELIVERY;

-- Initial load

COPY INTO STAGE_SCH.DELIVERY (
    deliveryid, orderid, deliveryagentid, deliverystatus, estimatedtime, addressid, deliverydate,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/delivery/delivery-initial-load.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryid) AS delivery_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id_fk,
        deliverystatus::STRING AS delivery_status,
        estimatedtime::STRING AS estimated_time,
        TRY_TO_NUMBER(addressid) AS customer_address_id_fk,
        TRY_TO_TIMESTAMP_NTZ(deliverydate) AS delivery_date,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERY_STM
) AS S
ON T.delivery_id = S.delivery_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.delivery_agent_id_fk IS DISTINCT FROM S.delivery_agent_id_fk
    OR T.delivery_status IS DISTINCT FROM S.delivery_status
    OR T.estimated_time IS DISTINCT FROM S.estimated_time
    OR T.customer_address_id_fk IS DISTINCT FROM S.customer_address_id_fk
    OR T.delivery_date IS DISTINCT FROM S.delivery_date
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.delivery_agent_id_fk = S.delivery_agent_id_fk,
    T.delivery_status = S.delivery_status,
    T.estimated_time = S.estimated_time,
    T.customer_address_id_fk = S.customer_address_id_fk,
    T.delivery_date = S.delivery_date,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_id, order_id_fk, delivery_agent_id_fk, delivery_status, estimated_time,
    customer_address_id_fk, delivery_date, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_id, S.order_id_fk, S.delivery_agent_id_fk, S.delivery_status, S.estimated_time,
    S.customer_address_id_fk, S.delivery_date, S.created_date, S.modified_date, S._stg_file_name,
    S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 1

COPY INTO STAGE_SCH.DELIVERY (
    deliveryid, orderid, deliveryagentid, deliverystatus, estimatedtime, addressid, deliverydate,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/delivery/day-01-delivery.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryid) AS delivery_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id_fk,
        deliverystatus::STRING AS delivery_status,
        estimatedtime::STRING AS estimated_time,
        TRY_TO_NUMBER(addressid) AS customer_address_id_fk,
        TRY_TO_TIMESTAMP_NTZ(deliverydate) AS delivery_date,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERY_STM
) AS S
ON T.delivery_id = S.delivery_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.delivery_agent_id_fk IS DISTINCT FROM S.delivery_agent_id_fk
    OR T.delivery_status IS DISTINCT FROM S.delivery_status
    OR T.estimated_time IS DISTINCT FROM S.estimated_time
    OR T.customer_address_id_fk IS DISTINCT FROM S.customer_address_id_fk
    OR T.delivery_date IS DISTINCT FROM S.delivery_date
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.delivery_agent_id_fk = S.delivery_agent_id_fk,
    T.delivery_status = S.delivery_status,
    T.estimated_time = S.estimated_time,
    T.customer_address_id_fk = S.customer_address_id_fk,
    T.delivery_date = S.delivery_date,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_id, order_id_fk, delivery_agent_id_fk, delivery_status, estimated_time,
    customer_address_id_fk, delivery_date, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_id, S.order_id_fk, S.delivery_agent_id_fk, S.delivery_status, S.estimated_time,
    S.customer_address_id_fk, S.delivery_date, S.created_date, S.modified_date, S._stg_file_name,
    S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Day 2

COPY INTO STAGE_SCH.DELIVERY (
    deliveryid, orderid, deliveryagentid, deliverystatus, estimatedtime, addressid, deliverydate,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/delivery/day-02-delivery.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryid) AS delivery_id,
        TRY_TO_NUMBER(orderid) AS order_id_fk,
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id_fk,
        deliverystatus::STRING AS delivery_status,
        estimatedtime::STRING AS estimated_time,
        TRY_TO_NUMBER(addressid) AS customer_address_id_fk,
        TRY_TO_TIMESTAMP_NTZ(deliverydate) AS delivery_date,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERY_STM
) AS S
ON T.delivery_id = S.delivery_id
WHEN MATCHED AND (
    T.order_id_fk IS DISTINCT FROM S.order_id_fk
    OR T.delivery_agent_id_fk IS DISTINCT FROM S.delivery_agent_id_fk
    OR T.delivery_status IS DISTINCT FROM S.delivery_status
    OR T.estimated_time IS DISTINCT FROM S.estimated_time
    OR T.customer_address_id_fk IS DISTINCT FROM S.customer_address_id_fk
    OR T.delivery_date IS DISTINCT FROM S.delivery_date
)
THEN UPDATE SET
    T.order_id_fk = S.order_id_fk,
    T.delivery_agent_id_fk = S.delivery_agent_id_fk,
    T.delivery_status = S.delivery_status,
    T.estimated_time = S.estimated_time,
    T.customer_address_id_fk = S.customer_address_id_fk,
    T.delivery_date = S.delivery_date,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_id, order_id_fk, delivery_agent_id_fk, delivery_status, estimated_time,
    customer_address_id_fk, delivery_date, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_id, S.order_id_fk, S.delivery_agent_id_fk, S.delivery_status, S.estimated_time,
    S.customer_address_id_fk, S.delivery_date, S.created_date, S.modified_date, S._stg_file_name,
    S._stg_file_load_ts, S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT delivery_id, COUNT(*) AS record_count
FROM CLEAN_SCH.DELIVERY
GROUP BY delivery_id
HAVING COUNT(*) > 1;

SELECT COUNT(*) AS clean_records FROM CLEAN_SCH.DELIVERY;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.DELIVERY_STM;

-- Clean changes remain pending until the fact merge runs.

SELECT COUNT(*) AS pending_fact_changes FROM CLEAN_SCH.DELIVERY_STM;
