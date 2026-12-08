-- Customer dimension
-- Load the initial file, then day 1 and day 2.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.CUSTOMER (
    customerid TEXT,
    name TEXT,
    mobile TEXT WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email TEXT WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    loginbyusing TEXT,
    gender TEXT WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob TEXT WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary TEXT,
    preferences TEXT,
    createddate TEXT,
    modifieddate TEXT,

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.CUSTOMER_STM
    ON TABLE STAGE_SCH.CUSTOMER
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.CUSTOMER (
    customer_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    customer_id STRING NOT NULL,
    name STRING(100) NOT NULL,
    mobile STRING(15) WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email STRING(100) WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    login_by_using STRING(50),
    gender STRING(10) WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob DATE WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary DATE,
    preferences STRING,
    created_dt TIMESTAMP_TZ,
    modified_dt TIMESTAMP_TZ,

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.CUSTOMER_STM
    ON TABLE CLEAN_SCH.CUSTOMER;

-- One row per historical version
CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.CUSTOMER_DIM (
    customer_hk NUMBER PRIMARY KEY,
    customer_id STRING NOT NULL,
    name STRING(100) NOT NULL,
    mobile STRING(15) WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    email STRING(100) WITH TAG (COMMON.PII_POLICY_TAG = 'EMAIL'),
    login_by_using STRING(50),
    gender STRING(10) WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    dob DATE WITH TAG (COMMON.PII_POLICY_TAG = 'PII'),
    anniversary DATE,
    preferences STRING,
    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);

-- Initial load
COPY INTO STAGE_SCH.CUSTOMER (
    customerid, name, mobile, email, loginbyusing,
    gender, dob, anniversary, preferences, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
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
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/customer/customers-initial.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.CUSTOMER AS target
USING (
    SELECT
        customerid::STRING AS customer_id,
        name::STRING AS name,
        mobile::STRING AS mobile,
        email::STRING AS email,
        loginbyusing::STRING AS login_by_using,
        gender::STRING AS gender,
        TRY_TO_DATE(dob, 'YYYY-MM-DD') AS dob,
        TRY_TO_DATE(anniversary, 'YYYY-MM-DD') AS anniversary,
        preferences::STRING AS preferences,

        COALESCE(
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS created_dt,
        COALESCE(
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMER_STM
) AS source
ON target.customer_id = source.customer_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.mobile IS DISTINCT FROM source.mobile
    OR target.email IS DISTINCT FROM source.email
    OR target.login_by_using IS DISTINCT FROM source.login_by_using
    OR target.gender IS DISTINCT FROM source.gender
    OR target.dob IS DISTINCT FROM source.dob
    OR target.anniversary IS DISTINCT FROM source.anniversary
    OR target.preferences IS DISTINCT FROM source.preferences
)
THEN UPDATE SET
    target.name = source.name,
    target.mobile = source.mobile,
    target.email = source.email,
    target.login_by_using = source.login_by_using,
    target.gender = source.gender,
    target.dob = source.dob,
    target.anniversary = source.anniversary,
    target.preferences = source.preferences,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = source._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob, source.anniversary,
    source.preferences, source.created_dt, source.modified_dt,
    source._stg_file_name, source._stg_file_load_ts,
    source._stg_file_md5, source._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.CUSTOMER_DIM AS target
USING CLEAN_SCH.CUSTOMER_STM AS source
ON target.customer_id = source.customer_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.mobile IS NOT DISTINCT FROM source.mobile
AND target.email IS NOT DISTINCT FROM source.email
AND target.login_by_using IS NOT DISTINCT FROM source.login_by_using
AND target.gender IS NOT DISTINCT FROM source.gender
AND target.dob IS NOT DISTINCT FROM source.dob
AND target.anniversary IS NOT DISTINCT FROM source.anniversary
AND target.preferences IS NOT DISTINCT FROM source.preferences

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
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 1
COPY INTO STAGE_SCH.CUSTOMER (
    customerid, name, mobile, email, loginbyusing,
    gender, dob, anniversary, preferences, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT,
        $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT, $11::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer/day-01-insert-customer.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.CUSTOMER AS target
USING (
    SELECT
        customerid::STRING AS customer_id,
        name::STRING AS name,
        mobile::STRING AS mobile,
        email::STRING AS email,
        loginbyusing::STRING AS login_by_using,
        gender::STRING AS gender,
        TRY_TO_DATE(dob, 'YYYY-MM-DD') AS dob,
        TRY_TO_DATE(anniversary, 'YYYY-MM-DD') AS anniversary,
        preferences::STRING AS preferences,

        COALESCE(
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS created_dt,
        COALESCE(
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMER_STM
) AS source
ON target.customer_id = source.customer_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.mobile IS DISTINCT FROM source.mobile
    OR target.email IS DISTINCT FROM source.email
    OR target.login_by_using IS DISTINCT FROM source.login_by_using
    OR target.gender IS DISTINCT FROM source.gender
    OR target.dob IS DISTINCT FROM source.dob
    OR target.anniversary IS DISTINCT FROM source.anniversary
    OR target.preferences IS DISTINCT FROM source.preferences
)
THEN UPDATE SET
    target.name = source.name,
    target.mobile = source.mobile,
    target.email = source.email,
    target.login_by_using = source.login_by_using,
    target.gender = source.gender,
    target.dob = source.dob,
    target.anniversary = source.anniversary,
    target.preferences = source.preferences,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = source._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob, source.anniversary,
    source.preferences, source.created_dt, source.modified_dt,
    source._stg_file_name, source._stg_file_load_ts,
    source._stg_file_md5, source._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.CUSTOMER_DIM AS target
USING CLEAN_SCH.CUSTOMER_STM AS source
ON target.customer_id = source.customer_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.mobile IS NOT DISTINCT FROM source.mobile
AND target.email IS NOT DISTINCT FROM source.email
AND target.login_by_using IS NOT DISTINCT FROM source.login_by_using
AND target.gender IS NOT DISTINCT FROM source.gender
AND target.dob IS NOT DISTINCT FROM source.dob
AND target.anniversary IS NOT DISTINCT FROM source.anniversary
AND target.preferences IS NOT DISTINCT FROM source.preferences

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
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 2
COPY INTO STAGE_SCH.CUSTOMER (
    customerid, name, mobile, email, loginbyusing,
    gender, dob, anniversary, preferences, createddate, modifieddate,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT,
        $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT, $11::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer/day-02-insert-update.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.CUSTOMER AS target
USING (
    SELECT
        customerid::STRING AS customer_id,
        name::STRING AS name,
        mobile::STRING AS mobile,
        email::STRING AS email,
        loginbyusing::STRING AS login_by_using,
        gender::STRING AS gender,
        TRY_TO_DATE(dob, 'YYYY-MM-DD') AS dob,
        TRY_TO_DATE(anniversary, 'YYYY-MM-DD') AS anniversary,
        preferences::STRING AS preferences,

        COALESCE(
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(createddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS created_dt,
        COALESCE(
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD"T"HH24:MI:SS.FF6'),
            TRY_TO_TIMESTAMP_TZ(modifieddate, 'YYYY-MM-DD HH24:MI:SS.FF6')
        ) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMER_STM
) AS source
ON target.customer_id = source.customer_id

WHEN MATCHED AND (
    target.name IS DISTINCT FROM source.name
    OR target.mobile IS DISTINCT FROM source.mobile
    OR target.email IS DISTINCT FROM source.email
    OR target.login_by_using IS DISTINCT FROM source.login_by_using
    OR target.gender IS DISTINCT FROM source.gender
    OR target.dob IS DISTINCT FROM source.dob
    OR target.anniversary IS DISTINCT FROM source.anniversary
    OR target.preferences IS DISTINCT FROM source.preferences
)
THEN UPDATE SET
    target.name = source.name,
    target.mobile = source.mobile,
    target.email = source.email,
    target.login_by_using = source.login_by_using,
    target.gender = source.gender,
    target.dob = source.dob,
    target.anniversary = source.anniversary,
    target.preferences = source.preferences,
    target.created_dt = source.created_dt,
    target.modified_dt = source.modified_dt,
    target._stg_file_name = source._stg_file_name,
    target._stg_file_load_ts = source._stg_file_load_ts,
    target._stg_file_md5 = source._stg_file_md5,
    target._copy_data_ts = source._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences, created_dt, modified_dt,
    _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob, source.anniversary,
    source.preferences, source.created_dt, source.modified_dt,
    source._stg_file_name, source._stg_file_load_ts,
    source._stg_file_md5, source._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.CUSTOMER_DIM AS target
USING CLEAN_SCH.CUSTOMER_STM AS source
ON target.customer_id = source.customer_id
AND target.is_current = TRUE
AND target.name IS NOT DISTINCT FROM source.name
AND target.mobile IS NOT DISTINCT FROM source.mobile
AND target.email IS NOT DISTINCT FROM source.email
AND target.login_by_using IS NOT DISTINCT FROM source.login_by_using
AND target.gender IS NOT DISTINCT FROM source.gender
AND target.dob IS NOT DISTINCT FROM source.dob
AND target.anniversary IS NOT DISTINCT FROM source.anniversary
AND target.preferences IS NOT DISTINCT FROM source.preferences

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
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

WHEN NOT MATCHED
AND source.METADATA$ACTION = 'INSERT'
AND source.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_hk, customer_id, name, mobile, email, login_by_using,
    gender, dob, anniversary, preferences,
    eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(source.customer_id, source.name, source.mobile, source.email, source.login_by_using,
        source.gender, source.dob, source.anniversary, source.preferences, CURRENT_TIMESTAMP()),
    source.customer_id, source.name, source.mobile, source.email,
    source.login_by_using, source.gender, source.dob,
    source.anniversary, source.preferences,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Each source ID should have one clean row.
SELECT customer_id, COUNT(*) AS record_count
FROM CLEAN_SCH.CUSTOMER
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- Each clean row should have one current dimension version.
SELECT C.customer_id, COUNT(D.customer_id) AS current_versions
FROM CLEAN_SCH.CUSTOMER C
LEFT JOIN CONSUMPTION_SCH.CUSTOMER_DIM D
    ON C.customer_id = D.customer_id AND D.is_current = TRUE
GROUP BY C.customer_id
HAVING COUNT(D.customer_id) <> 1;

SELECT customer_hk, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.CUSTOMER_DIM
GROUP BY customer_hk
HAVING COUNT(*) > 1;

SELECT is_current, COUNT(*) AS record_count FROM CONSUMPTION_SCH.CUSTOMER_DIM GROUP BY is_current;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.CUSTOMER_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.CUSTOMER_STM;
