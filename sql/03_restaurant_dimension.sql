-- Restaurant dimension
-- Load the initial file, then day 1 and day 2.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.RESTAURANT (
    restaurantid TEXT,
    name TEXT,
    cuisinetype TEXT,
    pricing_for_2 TEXT,
    restaurant_phone TEXT
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operatinghours TEXT,
    locationid TEXT,
    activeflag TEXT,
    openstatus TEXT,
    locality TEXT,
    restaurant_address TEXT,
    latitude TEXT,
    longitude TEXT,
    createddate TEXT,
    modifieddate TEXT,

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.RESTAURANT_STM
    ON TABLE STAGE_SCH.RESTAURANT
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.RESTAURANT (
    restaurant_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    restaurant_id NUMBER UNIQUE,
    name STRING(100) NOT NULL,
    cuisine_type STRING,
    pricing_for_two NUMBER(10,2),
    restaurant_phone STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operating_hours STRING(100),
    location_id_fk NUMBER,
    active_flag STRING(10),
    open_status STRING(10),
    locality STRING(100),
    restaurant_address STRING,
    latitude NUMBER(9,6),
    longitude NUMBER(9,6),
    created_dt TIMESTAMP_TZ,
    modified_dt TIMESTAMP_TZ,

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.RESTAURANT_STM
    ON TABLE CLEAN_SCH.RESTAURANT;

-- One row per historical version
CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.RESTAURANT_DIM (
    restaurant_hk NUMBER PRIMARY KEY,
    restaurant_id NUMBER,
    name STRING(100),
    cuisine_type STRING,
    pricing_for_two NUMBER(10,2),
    restaurant_phone STRING(15)
        WITH TAG (COMMON.PII_POLICY_TAG = 'SENSITIVE'),
    operating_hours STRING(100),
    location_id_fk NUMBER,
    active_flag STRING(10),
    open_status STRING(10),
    locality STRING(100),
    restaurant_address STRING,
    latitude NUMBER(9,6),
    longitude NUMBER(9,6),

    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);

-- Initial load
COPY INTO STAGE_SCH.RESTAURANT (
    restaurantid,
    name,
    cuisinetype,
    pricing_for_2,
    restaurant_phone,
    operatinghours,
    locationid,
    activeflag,
    openstatus,
    locality,
    restaurant_address,
    latitude,
    longitude,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT,
        $2::TEXT,
        $3::TEXT,
        $4::TEXT,
        $5::TEXT,
        $6::TEXT,
        $7::TEXT,
        $8::TEXT,
        $9::TEXT,
        $10::TEXT,
        $11::TEXT,
        $12::TEXT,
        $13::TEXT,
        $14::TEXT,
        $15::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/restaurant/restaurant-delhi+NCR.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT AS target

USING (
    SELECT
        TRY_CAST(restaurantid AS NUMBER)
            AS restaurant_id,

        TRY_CAST(name AS STRING)
            AS name,

        TRY_CAST(cuisinetype AS STRING)
            AS cuisine_type,

        TRY_CAST(pricing_for_2 AS NUMBER(10,2))
            AS pricing_for_two,

        TRY_CAST(restaurant_phone AS STRING)
            AS restaurant_phone,

        TRY_CAST(operatinghours AS STRING)
            AS operating_hours,

        TRY_CAST(locationid AS NUMBER)
            AS location_id_fk,

        TRY_CAST(activeflag AS STRING)
            AS active_flag,

        TRY_CAST(openstatus AS STRING)
            AS open_status,

        TRY_CAST(locality AS STRING)
            AS locality,

        TRY_CAST(restaurant_address AS STRING)
            AS restaurant_address,

        TRY_CAST(latitude AS NUMBER(9,6))
            AS latitude,

        TRY_CAST(longitude AS NUMBER(9,6))
            AS longitude,

        TRY_TO_TIMESTAMP_NTZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS created_dt,

        TRY_TO_TIMESTAMP_NTZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS modified_dt,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5

    FROM STAGE_SCH.RESTAURANT_STM

) AS source

ON target.restaurant_id = source.restaurant_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.cuisine_type IS DISTINCT FROM source.cuisine_type
    OR target.pricing_for_two IS DISTINCT FROM source.pricing_for_two
    OR target.restaurant_phone IS DISTINCT FROM source.restaurant_phone
    OR target.operating_hours IS DISTINCT FROM source.operating_hours
    OR target.location_id_fk IS DISTINCT FROM source.location_id_fk
    OR target.active_flag IS DISTINCT FROM source.active_flag
    OR target.open_status IS DISTINCT FROM source.open_status
    OR target.locality IS DISTINCT FROM source.locality
    OR target.restaurant_address IS DISTINCT FROM source.restaurant_address
    OR target.latitude IS DISTINCT FROM source.latitude
    OR target.longitude IS DISTINCT FROM source.longitude
)
THEN UPDATE SET

    target.name = source.name,
    target.cuisine_type = source.cuisine_type,
    target.pricing_for_two = source.pricing_for_two,
    target.restaurant_phone = source.restaurant_phone,
    target.operating_hours = source.operating_hours,
    target.location_id_fk = source.location_id_fk,
    target.active_flag = source.active_flag,
    target.open_status = source.open_status,
    target.locality = source.locality,
    target.restaurant_address = source.restaurant_address,
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5

WHEN NOT MATCHED THEN INSERT (
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5
)
VALUES (
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    source.created_dt,
    source.modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_DIM AS target

USING CLEAN_SCH.RESTAURANT_STM AS source

ON target.restaurant_id = source.restaurant_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.cuisine_type IS NOT DISTINCT FROM source.cuisine_type
AND target.pricing_for_two IS NOT DISTINCT FROM source.pricing_for_two
AND target.restaurant_phone IS NOT DISTINCT FROM source.restaurant_phone
AND target.operating_hours IS NOT DISTINCT FROM source.operating_hours
AND target.location_id_fk IS NOT DISTINCT FROM source.location_id_fk
AND target.active_flag IS NOT DISTINCT FROM source.active_flag
AND target.open_status IS NOT DISTINCT FROM source.open_status
AND target.locality IS NOT DISTINCT FROM source.locality
AND target.restaurant_address IS NOT DISTINCT FROM source.restaurant_address
AND target.latitude IS NOT DISTINCT FROM source.latitude
AND target.longitude IS NOT DISTINCT FROM source.longitude

WHEN MATCHED
AND source.METADATA$ACTION = 'DELETE'
AND source.METADATA$ISUPDATE = TRUE

THEN UPDATE SET
    target.eff_end_date = CURRENT_TIMESTAMP(),
    target.is_current = FALSE

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = TRUE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Day 1
COPY INTO STAGE_SCH.RESTAURANT (
    restaurantid,
    name,
    cuisinetype,
    pricing_for_2,
    restaurant_phone,
    operatinghours,
    locationid,
    activeflag,
    openstatus,
    locality,
    restaurant_address,
    latitude,
    longitude,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT,
        $2::TEXT,
        $3::TEXT,
        $4::TEXT,
        $5::TEXT,
        $6::TEXT,
        $7::TEXT,
        $8::TEXT,
        $9::TEXT,
        $10::TEXT,
        $11::TEXT,
        $12::TEXT,
        $13::TEXT,
        $14::TEXT,
        $15::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/restaurant/day-01-insert-restaurant-delhi+NCR.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT AS target

USING (
    SELECT
        TRY_CAST(restaurantid AS NUMBER)
            AS restaurant_id,

        TRY_CAST(name AS STRING)
            AS name,

        TRY_CAST(cuisinetype AS STRING)
            AS cuisine_type,

        TRY_CAST(pricing_for_2 AS NUMBER(10,2))
            AS pricing_for_two,

        TRY_CAST(restaurant_phone AS STRING)
            AS restaurant_phone,

        TRY_CAST(operatinghours AS STRING)
            AS operating_hours,

        TRY_CAST(locationid AS NUMBER)
            AS location_id_fk,

        TRY_CAST(activeflag AS STRING)
            AS active_flag,

        TRY_CAST(openstatus AS STRING)
            AS open_status,

        TRY_CAST(locality AS STRING)
            AS locality,

        TRY_CAST(restaurant_address AS STRING)
            AS restaurant_address,

        TRY_CAST(latitude AS NUMBER(9,6))
            AS latitude,

        TRY_CAST(longitude AS NUMBER(9,6))
            AS longitude,

        TRY_TO_TIMESTAMP_NTZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS created_dt,

        TRY_TO_TIMESTAMP_NTZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS modified_dt,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5

    FROM STAGE_SCH.RESTAURANT_STM

) AS source

ON target.restaurant_id = source.restaurant_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.cuisine_type IS DISTINCT FROM source.cuisine_type
    OR target.pricing_for_two IS DISTINCT FROM source.pricing_for_two
    OR target.restaurant_phone IS DISTINCT FROM source.restaurant_phone
    OR target.operating_hours IS DISTINCT FROM source.operating_hours
    OR target.location_id_fk IS DISTINCT FROM source.location_id_fk
    OR target.active_flag IS DISTINCT FROM source.active_flag
    OR target.open_status IS DISTINCT FROM source.open_status
    OR target.locality IS DISTINCT FROM source.locality
    OR target.restaurant_address IS DISTINCT FROM source.restaurant_address
    OR target.latitude IS DISTINCT FROM source.latitude
    OR target.longitude IS DISTINCT FROM source.longitude
)
THEN UPDATE SET

    target.name = source.name,
    target.cuisine_type = source.cuisine_type,
    target.pricing_for_two = source.pricing_for_two,
    target.restaurant_phone = source.restaurant_phone,
    target.operating_hours = source.operating_hours,
    target.location_id_fk = source.location_id_fk,
    target.active_flag = source.active_flag,
    target.open_status = source.open_status,
    target.locality = source.locality,
    target.restaurant_address = source.restaurant_address,
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5

WHEN NOT MATCHED THEN INSERT (
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5
)
VALUES (
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    source.created_dt,
    source.modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_DIM AS target

USING CLEAN_SCH.RESTAURANT_STM AS source

ON target.restaurant_id = source.restaurant_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.cuisine_type IS NOT DISTINCT FROM source.cuisine_type
AND target.pricing_for_two IS NOT DISTINCT FROM source.pricing_for_two
AND target.restaurant_phone IS NOT DISTINCT FROM source.restaurant_phone
AND target.operating_hours IS NOT DISTINCT FROM source.operating_hours
AND target.location_id_fk IS NOT DISTINCT FROM source.location_id_fk
AND target.active_flag IS NOT DISTINCT FROM source.active_flag
AND target.open_status IS NOT DISTINCT FROM source.open_status
AND target.locality IS NOT DISTINCT FROM source.locality
AND target.restaurant_address IS NOT DISTINCT FROM source.restaurant_address
AND target.latitude IS NOT DISTINCT FROM source.latitude
AND target.longitude IS NOT DISTINCT FROM source.longitude

WHEN MATCHED
AND source.METADATA$ACTION = 'DELETE'
AND source.METADATA$ISUPDATE = TRUE

THEN UPDATE SET
    target.eff_end_date = CURRENT_TIMESTAMP(),
    target.is_current = FALSE

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = TRUE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Day 2
COPY INTO STAGE_SCH.RESTAURANT (
    restaurantid,
    name,
    cuisinetype,
    pricing_for_2,
    restaurant_phone,
    operatinghours,
    locationid,
    activeflag,
    openstatus,
    locality,
    restaurant_address,
    latitude,
    longitude,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT,
        $2::TEXT,
        $3::TEXT,
        $4::TEXT,
        $5::TEXT,
        $6::TEXT,
        $7::TEXT,
        $8::TEXT,
        $9::TEXT,
        $10::TEXT,
        $11::TEXT,
        $12::TEXT,
        $13::TEXT,
        $14::TEXT,
        $15::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/restaurant/day-02-upsert-restaurant-delhi+NCR.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT AS target

USING (
    SELECT
        TRY_CAST(restaurantid AS NUMBER)
            AS restaurant_id,

        TRY_CAST(name AS STRING)
            AS name,

        TRY_CAST(cuisinetype AS STRING)
            AS cuisine_type,

        TRY_CAST(pricing_for_2 AS NUMBER(10,2))
            AS pricing_for_two,

        TRY_CAST(restaurant_phone AS STRING)
            AS restaurant_phone,

        TRY_CAST(operatinghours AS STRING)
            AS operating_hours,

        TRY_CAST(locationid AS NUMBER)
            AS location_id_fk,

        TRY_CAST(activeflag AS STRING)
            AS active_flag,

        TRY_CAST(openstatus AS STRING)
            AS open_status,

        TRY_CAST(locality AS STRING)
            AS locality,

        TRY_CAST(restaurant_address AS STRING)
            AS restaurant_address,

        TRY_CAST(latitude AS NUMBER(9,6))
            AS latitude,

        TRY_CAST(longitude AS NUMBER(9,6))
            AS longitude,

        TRY_TO_TIMESTAMP_NTZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS created_dt,

        TRY_TO_TIMESTAMP_NTZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS.FF9'
        ) AS modified_dt,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5

    FROM STAGE_SCH.RESTAURANT_STM

) AS source

ON target.restaurant_id = source.restaurant_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.cuisine_type IS DISTINCT FROM source.cuisine_type
    OR target.pricing_for_two IS DISTINCT FROM source.pricing_for_two
    OR target.restaurant_phone IS DISTINCT FROM source.restaurant_phone
    OR target.operating_hours IS DISTINCT FROM source.operating_hours
    OR target.location_id_fk IS DISTINCT FROM source.location_id_fk
    OR target.active_flag IS DISTINCT FROM source.active_flag
    OR target.open_status IS DISTINCT FROM source.open_status
    OR target.locality IS DISTINCT FROM source.locality
    OR target.restaurant_address IS DISTINCT FROM source.restaurant_address
    OR target.latitude IS DISTINCT FROM source.latitude
    OR target.longitude IS DISTINCT FROM source.longitude
)
THEN UPDATE SET

    target.name = source.name,
    target.cuisine_type = source.cuisine_type,
    target.pricing_for_two = source.pricing_for_two,
    target.restaurant_phone = source.restaurant_phone,
    target.operating_hours = source.operating_hours,
    target.location_id_fk = source.location_id_fk,
    target.active_flag = source.active_flag,
    target.open_status = source.open_status,
    target.locality = source.locality,
    target.restaurant_address = source.restaurant_address,
    target.latitude = source.latitude,
    target.longitude = source.longitude,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5

WHEN NOT MATCHED THEN INSERT (
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5
)
VALUES (
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    source.created_dt,
    source.modified_dt,
    source._stg_file_name,
    source._stg_file_load_ts,
    source._stg_file_md5
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_DIM AS target

USING CLEAN_SCH.RESTAURANT_STM AS source

ON target.restaurant_id = source.restaurant_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.cuisine_type IS NOT DISTINCT FROM source.cuisine_type
AND target.pricing_for_two IS NOT DISTINCT FROM source.pricing_for_two
AND target.restaurant_phone IS NOT DISTINCT FROM source.restaurant_phone
AND target.operating_hours IS NOT DISTINCT FROM source.operating_hours
AND target.location_id_fk IS NOT DISTINCT FROM source.location_id_fk
AND target.active_flag IS NOT DISTINCT FROM source.active_flag
AND target.open_status IS NOT DISTINCT FROM source.open_status
AND target.locality IS NOT DISTINCT FROM source.locality
AND target.restaurant_address IS NOT DISTINCT FROM source.restaurant_address
AND target.latitude IS NOT DISTINCT FROM source.latitude
AND target.longitude IS NOT DISTINCT FROM source.longitude

WHEN MATCHED
AND source.METADATA$ACTION = 'DELETE'
AND source.METADATA$ISUPDATE = TRUE

THEN UPDATE SET
    target.eff_end_date = CURRENT_TIMESTAMP(),
    target.is_current = FALSE

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = TRUE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE

THEN INSERT (
    restaurant_hk,
    restaurant_id,
    name,
    cuisine_type,
    pricing_for_two,
    restaurant_phone,
    operating_hours,
    location_id_fk,
    active_flag,
    open_status,
    locality,
    restaurant_address,
    latitude,
    longitude,
    eff_start_date,
    eff_end_date,
    is_current
)
VALUES (
    HASH(source.restaurant_id, source.name, source.cuisine_type, source.pricing_for_two,
        source.restaurant_phone, source.operating_hours, source.location_id_fk, source.active_flag,
        source.open_status, source.locality, source.restaurant_address, source.latitude,
        source.longitude, CURRENT_TIMESTAMP()),
    source.restaurant_id,
    source.name,
    source.cuisine_type,
    source.pricing_for_two,
    source.restaurant_phone,
    source.operating_hours,
    source.location_id_fk,
    source.active_flag,
    source.open_status,
    source.locality,
    source.restaurant_address,
    source.latitude,
    source.longitude,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Each source ID should have one clean row.
SELECT restaurant_id, COUNT(*) AS record_count
FROM CLEAN_SCH.RESTAURANT
GROUP BY restaurant_id
HAVING COUNT(*) > 1;

-- Each clean row should have one current dimension version.
SELECT C.restaurant_id, COUNT(D.restaurant_id) AS current_versions
FROM CLEAN_SCH.RESTAURANT C
LEFT JOIN CONSUMPTION_SCH.RESTAURANT_DIM D
    ON C.restaurant_id = D.restaurant_id AND D.is_current = TRUE
GROUP BY C.restaurant_id
HAVING COUNT(D.restaurant_id) <> 1;

SELECT restaurant_hk, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.RESTAURANT_DIM
GROUP BY restaurant_hk
HAVING COUNT(*) > 1;

SELECT is_current, COUNT(*) AS record_count FROM CONSUMPTION_SCH.RESTAURANT_DIM GROUP BY is_current;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.RESTAURANT_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.RESTAURANT_STM;
