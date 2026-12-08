-- Delivery agent dimension
-- Load the initial file, then day 1 and day 2.

-- Session context
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw values and file metadata
CREATE TABLE IF NOT EXISTS STAGE_SCH.DELIVERYAGENT (
    deliveryagentid TEXT,
    name TEXT,
    phone TEXT,
    vehicletype TEXT,
    locationid TEXT,
    status TEXT,
    gender TEXT,
    rating TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Create the stream before loading any rows.
CREATE STREAM IF NOT EXISTS STAGE_SCH.DELIVERYAGENT_STM
    ON TABLE STAGE_SCH.DELIVERYAGENT
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.DELIVERY_AGENT (
    delivery_agent_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    delivery_agent_id NUMBER NOT NULL,
    name STRING NOT NULL,
    phone STRING NOT NULL,
    vehicle_type STRING NOT NULL,
    location_id_fk NUMBER,
    status STRING,
    gender STRING,
    rating NUMBER(4,2),
    created_dt TIMESTAMP_NTZ,
    modified_dt TIMESTAMP_NTZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.DELIVERY_AGENT_STM
    ON TABLE CLEAN_SCH.DELIVERY_AGENT;

-- One row per historical version
CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.DELIVERY_AGENT_DIM (
    delivery_agent_hk NUMBER PRIMARY KEY,
    delivery_agent_id NUMBER NOT NULL,
    name STRING NOT NULL,
    phone STRING NOT NULL,
    vehicle_type STRING NOT NULL,
    location_id_fk NUMBER,
    status STRING,
    gender STRING,
    rating NUMBER(4,2),
    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);

-- Initial load: delivery-agent-initial.csv

COPY INTO STAGE_SCH.DELIVERYAGENT (
    deliveryagentid, name, phone, vehicletype, locationid, status, gender, rating, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/delivery_agent/delivery-agent-initial.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY_AGENT AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id,
        name::STRING AS name,
        phone::STRING AS phone,
        vehicletype::STRING AS vehicle_type,
        TRY_TO_NUMBER(locationid) AS location_id_fk,
        status::STRING AS status,
        gender::STRING AS gender,
        TRY_TO_DECIMAL(rating, 4, 2) AS rating,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERYAGENT_STM
) AS S
ON T.delivery_agent_id = S.delivery_agent_id
WHEN MATCHED AND (
    T.name IS DISTINCT FROM S.name
    OR T.phone IS DISTINCT FROM S.phone
    OR T.vehicle_type IS DISTINCT FROM S.vehicle_type
    OR T.location_id_fk IS DISTINCT FROM S.location_id_fk
    OR T.status IS DISTINCT FROM S.status
    OR T.gender IS DISTINCT FROM S.gender
    OR T.rating IS DISTINCT FROM S.rating
)
THEN UPDATE SET
    T.name = S.name,
    T.phone = S.phone,
    T.vehicle_type = S.vehicle_type,
    T.location_id_fk = S.location_id_fk,
    T.status = S.status,
    T.gender = S.gender,
    T.rating = S.rating,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender, rating,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
    S.rating, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.DELIVERY_AGENT_DIM AS T
USING CLEAN_SCH.DELIVERY_AGENT_STM AS S
ON T.delivery_agent_id = S.delivery_agent_id
AND T.is_current = TRUE
AND T.name IS NOT DISTINCT FROM S.name
AND T.phone IS NOT DISTINCT FROM S.phone
AND T.vehicle_type IS NOT DISTINCT FROM S.vehicle_type
AND T.location_id_fk IS NOT DISTINCT FROM S.location_id_fk
AND T.status IS NOT DISTINCT FROM S.status
AND T.gender IS NOT DISTINCT FROM S.gender
AND T.rating IS NOT DISTINCT FROM S.rating

-- Expire the previous version.
WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_date = CURRENT_TIMESTAMP(),
    T.is_current = FALSE

-- Insert the replacement version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 1: day-01-delivery-agent.csv

COPY INTO STAGE_SCH.DELIVERYAGENT (
    deliveryagentid, name, phone, vehicletype, locationid, status, gender, rating, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/delivery_agent/day-01-delivery-agent.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY_AGENT AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id,
        name::STRING AS name,
        phone::STRING AS phone,
        vehicletype::STRING AS vehicle_type,
        TRY_TO_NUMBER(locationid) AS location_id_fk,
        status::STRING AS status,
        gender::STRING AS gender,
        TRY_TO_DECIMAL(rating, 4, 2) AS rating,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERYAGENT_STM
) AS S
ON T.delivery_agent_id = S.delivery_agent_id
WHEN MATCHED AND (
    T.name IS DISTINCT FROM S.name
    OR T.phone IS DISTINCT FROM S.phone
    OR T.vehicle_type IS DISTINCT FROM S.vehicle_type
    OR T.location_id_fk IS DISTINCT FROM S.location_id_fk
    OR T.status IS DISTINCT FROM S.status
    OR T.gender IS DISTINCT FROM S.gender
    OR T.rating IS DISTINCT FROM S.rating
)
THEN UPDATE SET
    T.name = S.name,
    T.phone = S.phone,
    T.vehicle_type = S.vehicle_type,
    T.location_id_fk = S.location_id_fk,
    T.status = S.status,
    T.gender = S.gender,
    T.rating = S.rating,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender, rating,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
    S.rating, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.DELIVERY_AGENT_DIM AS T
USING CLEAN_SCH.DELIVERY_AGENT_STM AS S
ON T.delivery_agent_id = S.delivery_agent_id
AND T.is_current = TRUE
AND T.name IS NOT DISTINCT FROM S.name
AND T.phone IS NOT DISTINCT FROM S.phone
AND T.vehicle_type IS NOT DISTINCT FROM S.vehicle_type
AND T.location_id_fk IS NOT DISTINCT FROM S.location_id_fk
AND T.status IS NOT DISTINCT FROM S.status
AND T.gender IS NOT DISTINCT FROM S.gender
AND T.rating IS NOT DISTINCT FROM S.rating

-- Expire the previous version.
WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_date = CURRENT_TIMESTAMP(),
    T.is_current = FALSE

-- Insert the replacement version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 2: day-02-delivery-agent.csv

COPY INTO STAGE_SCH.DELIVERYAGENT (
    deliveryagentid, name, phone, vehicletype, locationid, status, gender, rating, createddate,
    modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/delivery_agent/day-02-delivery-agent.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.DELIVERY_AGENT AS T
USING (
    SELECT
        TRY_TO_NUMBER(deliveryagentid) AS delivery_agent_id,
        name::STRING AS name,
        phone::STRING AS phone,
        vehicletype::STRING AS vehicle_type,
        TRY_TO_NUMBER(locationid) AS location_id_fk,
        status::STRING AS status,
        gender::STRING AS gender,
        TRY_TO_DECIMAL(rating, 4, 2) AS rating,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.DELIVERYAGENT_STM
) AS S
ON T.delivery_agent_id = S.delivery_agent_id
WHEN MATCHED AND (
    T.name IS DISTINCT FROM S.name
    OR T.phone IS DISTINCT FROM S.phone
    OR T.vehicle_type IS DISTINCT FROM S.vehicle_type
    OR T.location_id_fk IS DISTINCT FROM S.location_id_fk
    OR T.status IS DISTINCT FROM S.status
    OR T.gender IS DISTINCT FROM S.gender
    OR T.rating IS DISTINCT FROM S.rating
)
THEN UPDATE SET
    T.name = S.name,
    T.phone = S.phone,
    T.vehicle_type = S.vehicle_type,
    T.location_id_fk = S.location_id_fk,
    T.status = S.status,
    T.gender = S.gender,
    T.rating = S.rating,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender, rating,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
    S.rating, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.DELIVERY_AGENT_DIM AS T
USING CLEAN_SCH.DELIVERY_AGENT_STM AS S
ON T.delivery_agent_id = S.delivery_agent_id
AND T.is_current = TRUE
AND T.name IS NOT DISTINCT FROM S.name
AND T.phone IS NOT DISTINCT FROM S.phone
AND T.vehicle_type IS NOT DISTINCT FROM S.vehicle_type
AND T.location_id_fk IS NOT DISTINCT FROM S.location_id_fk
AND T.status IS NOT DISTINCT FROM S.status
AND T.gender IS NOT DISTINCT FROM S.gender
AND T.rating IS NOT DISTINCT FROM S.rating

-- Expire the previous version.
WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_date = CURRENT_TIMESTAMP(),
    T.is_current = FALSE

-- Insert the replacement version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    delivery_agent_hk, delivery_agent_id, name, phone, vehicle_type, location_id_fk, status, gender,
    rating, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender,
        S.rating, CURRENT_TIMESTAMP()),
    S.delivery_agent_id, S.name, S.phone, S.vehicle_type, S.location_id_fk, S.status, S.gender, S.rating,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT delivery_agent_id, COUNT(*) AS record_count
FROM CLEAN_SCH.DELIVERY_AGENT
GROUP BY delivery_agent_id
HAVING COUNT(*) > 1;

-- Missing or duplicate current versions; should return no rows.
SELECT C.delivery_agent_id, COUNT(D.delivery_agent_id) AS current_versions
FROM CLEAN_SCH.DELIVERY_AGENT C
LEFT JOIN CONSUMPTION_SCH.DELIVERY_AGENT_DIM D
    ON C.delivery_agent_id = D.delivery_agent_id AND D.is_current = TRUE
GROUP BY C.delivery_agent_id
HAVING COUNT(D.delivery_agent_id) <> 1;

SELECT is_current, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.DELIVERY_AGENT_DIM
GROUP BY is_current;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.DELIVERYAGENT_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.DELIVERY_AGENT_STM;
