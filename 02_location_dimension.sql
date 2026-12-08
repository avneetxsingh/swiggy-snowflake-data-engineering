-- Location dimension
-- Load the initial file, then day 1 and day 2.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw source values
CREATE TABLE IF NOT EXISTS STAGE_SCH.LOCATION (
    locationid TEXT,
    city TEXT,
    state TEXT,
    zipcode TEXT,
    activeflag TEXT,
    createddate TEXT,
    modifieddate TEXT,

    _stg_file_name TEXT,
    _stg_file_load_ts TIMESTAMP,
    _stg_file_md5 TEXT,
    _copy_data_ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS STAGE_SCH.LOCATION_STM
    ON TABLE STAGE_SCH.LOCATION
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.RESTAURANT_LOCATION (
    restaurant_location_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    location_id NUMBER NOT NULL UNIQUE,
    city STRING(100) NOT NULL,
    state STRING(100) NOT NULL,
    state_code STRING(2) NOT NULL,
    is_union_territory BOOLEAN NOT NULL DEFAULT FALSE,
    capital_city_flag BOOLEAN NOT NULL DEFAULT FALSE,
    city_tier TEXT(6),
    zip_code STRING(10) NOT NULL,
    active_flag STRING(10) NOT NULL,
    created_ts TIMESTAMP_TZ NOT NULL,
    modified_ts TIMESTAMP_TZ,

    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.RESTAURANT_LOCATION_STM
    ON TABLE CLEAN_SCH.RESTAURANT_LOCATION;

-- One row per historical version
CREATE TABLE IF NOT EXISTS
CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM (
    restaurant_location_hk NUMBER PRIMARY KEY,
    location_id NUMBER(38,0) NOT NULL,
    city VARCHAR(100) NOT NULL,
    state VARCHAR(100) NOT NULL,
    state_code VARCHAR(2) NOT NULL,
    is_union_territory BOOLEAN NOT NULL DEFAULT FALSE,
    capital_city_flag BOOLEAN NOT NULL DEFAULT FALSE,
    city_tier VARCHAR(6),
    zip_code VARCHAR(10) NOT NULL,
    active_flag VARCHAR(10) NOT NULL,

    eff_start_dt TIMESTAMP_TZ(9) NOT NULL,
    eff_end_dt TIMESTAMP_TZ(9),
    current_flag BOOLEAN NOT NULL DEFAULT TRUE
);

-- Initial load
COPY INTO STAGE_SCH.LOCATION (
    locationid,
    city,
    state,
    zipcode,
    activeflag,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/location/
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT_LOCATION AS T
USING (
    SELECT
        locationid::NUMBER AS location_id,
        city::STRING AS city,

        IFF(L.state = 'Delhi', 'New Delhi', L.state)
            AS state,

        DECODE(
            L.state,
            'Delhi', 'DL',
            'Maharashtra', 'MH',
            'Uttar Pradesh', 'UP',
            'Gujarat', 'GJ',
            'Rajasthan', 'RJ',
            'Kerala', 'KL',
            'Punjab', 'PB',
            'Karnataka', 'KA',
            'Madhya Pradesh', 'MP',
            'Odisha', 'OR',
            'Chandigarh', 'CH',
            'West Bengal', 'WB',
            'Sikkim', 'SK',
            'Andhra Pradesh', 'AP',
            'Assam', 'AS',
            'Jammu and Kashmir', 'JK',
            'Puducherry', 'PY',
            'Uttarakhand', 'UK',
            'Himachal Pradesh', 'HP',
            'Tamil Nadu', 'TN',
            'Goa', 'GA',
            'Telangana', 'TG',
            'Chhattisgarh', 'CG',
            'Jharkhand', 'JH',
            'Bihar', 'BR',
            NULL
        ) AS state_code,

        L.state IN (
            'Delhi',
            'Chandigarh',
            'Puducherry',
            'Jammu and Kashmir'
        ) AS is_union_territory,

        (
            (L.state = 'Delhi' AND L.city = 'New Delhi')
            OR
            (L.state = 'Maharashtra' AND L.city = 'Mumbai')
        ) AS capital_city_flag,

        CASE
            WHEN L.city IN (
                'Mumbai', 'Delhi', 'Bengaluru',
                'Hyderabad', 'Chennai', 'Kolkata',
                'Pune', 'Ahmedabad'
            ) THEN 'Tier-1'

            WHEN L.city IN (
                'Jaipur', 'Lucknow', 'Kanpur',
                'Nagpur', 'Indore', 'Bhopal',
                'Patna', 'Vadodara', 'Coimbatore',
                'Ludhiana', 'Agra', 'Nashik',
                'Ranchi', 'Meerut', 'Raipur',
                'Guwahati', 'Chandigarh'
            ) THEN 'Tier-2'

            ELSE 'Tier-3'
        END AS city_tier,

        zipcode::STRING AS zip_code,
        activeflag::STRING AS active_flag,

        TO_TIMESTAMP_TZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS created_ts,

        TO_TIMESTAMP_TZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS modified_ts,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        CURRENT_TIMESTAMP() AS _copy_data_ts

    FROM STAGE_SCH.LOCATION_STM AS L

) AS S

ON T.location_id = S.location_id

WHEN MATCHED AND (
    T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.state_code IS DISTINCT FROM S.state_code
    OR T.is_union_territory IS DISTINCT FROM S.is_union_territory
    OR T.capital_city_flag IS DISTINCT FROM S.capital_city_flag
    OR T.city_tier IS DISTINCT FROM S.city_tier
    OR T.zip_code IS DISTINCT FROM S.zip_code
    OR T.active_flag IS DISTINCT FROM S.active_flag
)
THEN UPDATE SET
    T.city = S.city,
    T.state = S.state,
    T.state_code = S.state_code,
    T.is_union_territory = S.is_union_territory,
    T.capital_city_flag = S.capital_city_flag,
    T.city_tier = S.city_tier,
    T.zip_code = S.zip_code,
    T.active_flag = S.active_flag,
    T.modified_ts = S.modified_ts,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    created_ts,
    modified_ts,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    S.created_ts,
    S.modified_ts,
    S._stg_file_name,
    S._stg_file_load_ts,
    S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM AS T
USING CLEAN_SCH.RESTAURANT_LOCATION_STM AS S
ON T.location_id = S.location_id
AND T.current_flag = TRUE
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.state_code IS NOT DISTINCT FROM S.state_code
AND T.is_union_territory IS NOT DISTINCT FROM S.is_union_territory
AND T.capital_city_flag IS NOT DISTINCT FROM S.capital_city_flag
AND T.city_tier IS NOT DISTINCT FROM S.city_tier
AND T.zip_code IS NOT DISTINCT FROM S.zip_code
AND T.active_flag IS NOT DISTINCT FROM S.active_flag

WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_dt = CURRENT_TIMESTAMP(),
    T.current_flag = FALSE

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Day 1
COPY INTO STAGE_SCH.LOCATION (
    locationid,
    city,
    state,
    zipcode,
    activeflag,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/location/delta-day01-2rows-add.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT_LOCATION AS T
USING (
    SELECT
        locationid::NUMBER AS location_id,
        city::STRING AS city,

        IFF(L.state = 'Delhi', 'New Delhi', L.state)
            AS state,

        DECODE(
            L.state,
            'Delhi', 'DL',
            'Maharashtra', 'MH',
            'Uttar Pradesh', 'UP',
            'Gujarat', 'GJ',
            'Rajasthan', 'RJ',
            'Kerala', 'KL',
            'Punjab', 'PB',
            'Karnataka', 'KA',
            'Madhya Pradesh', 'MP',
            'Odisha', 'OR',
            'Chandigarh', 'CH',
            'West Bengal', 'WB',
            'Sikkim', 'SK',
            'Andhra Pradesh', 'AP',
            'Assam', 'AS',
            'Jammu and Kashmir', 'JK',
            'Puducherry', 'PY',
            'Uttarakhand', 'UK',
            'Himachal Pradesh', 'HP',
            'Tamil Nadu', 'TN',
            'Goa', 'GA',
            'Telangana', 'TG',
            'Chhattisgarh', 'CG',
            'Jharkhand', 'JH',
            'Bihar', 'BR',
            NULL
        ) AS state_code,

        L.state IN (
            'Delhi',
            'Chandigarh',
            'Puducherry',
            'Jammu and Kashmir'
        ) AS is_union_territory,

        (
            (L.state = 'Delhi' AND L.city = 'New Delhi')
            OR
            (L.state = 'Maharashtra' AND L.city = 'Mumbai')
        ) AS capital_city_flag,

        CASE
            WHEN L.city IN (
                'Mumbai', 'Delhi', 'Bengaluru',
                'Hyderabad', 'Chennai', 'Kolkata',
                'Pune', 'Ahmedabad'
            ) THEN 'Tier-1'

            WHEN L.city IN (
                'Jaipur', 'Lucknow', 'Kanpur',
                'Nagpur', 'Indore', 'Bhopal',
                'Patna', 'Vadodara', 'Coimbatore',
                'Ludhiana', 'Agra', 'Nashik',
                'Ranchi', 'Meerut', 'Raipur',
                'Guwahati', 'Chandigarh'
            ) THEN 'Tier-2'

            ELSE 'Tier-3'
        END AS city_tier,

        zipcode::STRING AS zip_code,
        activeflag::STRING AS active_flag,

        TO_TIMESTAMP_TZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS created_ts,

        TO_TIMESTAMP_TZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS modified_ts,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        CURRENT_TIMESTAMP() AS _copy_data_ts

    FROM STAGE_SCH.LOCATION_STM AS L

) AS S

ON T.location_id = S.location_id

WHEN MATCHED AND (
    T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.state_code IS DISTINCT FROM S.state_code
    OR T.is_union_territory IS DISTINCT FROM S.is_union_territory
    OR T.capital_city_flag IS DISTINCT FROM S.capital_city_flag
    OR T.city_tier IS DISTINCT FROM S.city_tier
    OR T.zip_code IS DISTINCT FROM S.zip_code
    OR T.active_flag IS DISTINCT FROM S.active_flag
)
THEN UPDATE SET
    T.city = S.city,
    T.state = S.state,
    T.state_code = S.state_code,
    T.is_union_territory = S.is_union_territory,
    T.capital_city_flag = S.capital_city_flag,
    T.city_tier = S.city_tier,
    T.zip_code = S.zip_code,
    T.active_flag = S.active_flag,
    T.modified_ts = S.modified_ts,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    created_ts,
    modified_ts,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    S.created_ts,
    S.modified_ts,
    S._stg_file_name,
    S._stg_file_load_ts,
    S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM AS T
USING CLEAN_SCH.RESTAURANT_LOCATION_STM AS S
ON T.location_id = S.location_id
AND T.current_flag = TRUE
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.state_code IS NOT DISTINCT FROM S.state_code
AND T.is_union_territory IS NOT DISTINCT FROM S.is_union_territory
AND T.capital_city_flag IS NOT DISTINCT FROM S.capital_city_flag
AND T.city_tier IS NOT DISTINCT FROM S.city_tier
AND T.zip_code IS NOT DISTINCT FROM S.zip_code
AND T.active_flag IS NOT DISTINCT FROM S.active_flag

WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_dt = CURRENT_TIMESTAMP(),
    T.current_flag = FALSE

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Day 2
COPY INTO STAGE_SCH.LOCATION (
    locationid,
    city,
    state,
    zipcode,
    activeflag,
    createddate,
    modifieddate,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
FROM (
    SELECT
        $1,
        $2,
        $3,
        $4,
        $5,
        $6,
        $7,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/location/delta-day02-2rows-update.csv
)
FILE_FORMAT = (
    FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT'
)
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.
MERGE INTO CLEAN_SCH.RESTAURANT_LOCATION AS T
USING (
    SELECT
        locationid::NUMBER AS location_id,
        city::STRING AS city,

        IFF(L.state = 'Delhi', 'New Delhi', L.state)
            AS state,

        DECODE(
            L.state,
            'Delhi', 'DL',
            'Maharashtra', 'MH',
            'Uttar Pradesh', 'UP',
            'Gujarat', 'GJ',
            'Rajasthan', 'RJ',
            'Kerala', 'KL',
            'Punjab', 'PB',
            'Karnataka', 'KA',
            'Madhya Pradesh', 'MP',
            'Odisha', 'OR',
            'Chandigarh', 'CH',
            'West Bengal', 'WB',
            'Sikkim', 'SK',
            'Andhra Pradesh', 'AP',
            'Assam', 'AS',
            'Jammu and Kashmir', 'JK',
            'Puducherry', 'PY',
            'Uttarakhand', 'UK',
            'Himachal Pradesh', 'HP',
            'Tamil Nadu', 'TN',
            'Goa', 'GA',
            'Telangana', 'TG',
            'Chhattisgarh', 'CG',
            'Jharkhand', 'JH',
            'Bihar', 'BR',
            NULL
        ) AS state_code,

        L.state IN (
            'Delhi',
            'Chandigarh',
            'Puducherry',
            'Jammu and Kashmir'
        ) AS is_union_territory,

        (
            (L.state = 'Delhi' AND L.city = 'New Delhi')
            OR
            (L.state = 'Maharashtra' AND L.city = 'Mumbai')
        ) AS capital_city_flag,

        CASE
            WHEN L.city IN (
                'Mumbai', 'Delhi', 'Bengaluru',
                'Hyderabad', 'Chennai', 'Kolkata',
                'Pune', 'Ahmedabad'
            ) THEN 'Tier-1'

            WHEN L.city IN (
                'Jaipur', 'Lucknow', 'Kanpur',
                'Nagpur', 'Indore', 'Bhopal',
                'Patna', 'Vadodara', 'Coimbatore',
                'Ludhiana', 'Agra', 'Nashik',
                'Ranchi', 'Meerut', 'Raipur',
                'Guwahati', 'Chandigarh'
            ) THEN 'Tier-2'

            ELSE 'Tier-3'
        END AS city_tier,

        zipcode::STRING AS zip_code,
        activeflag::STRING AS active_flag,

        TO_TIMESTAMP_TZ(
            createddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS created_ts,

        TO_TIMESTAMP_TZ(
            modifieddate,
            'YYYY-MM-DD HH24:MI:SS'
        ) AS modified_ts,

        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        CURRENT_TIMESTAMP() AS _copy_data_ts

    FROM STAGE_SCH.LOCATION_STM AS L

) AS S

ON T.location_id = S.location_id

WHEN MATCHED AND (
    T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.state_code IS DISTINCT FROM S.state_code
    OR T.is_union_territory IS DISTINCT FROM S.is_union_territory
    OR T.capital_city_flag IS DISTINCT FROM S.capital_city_flag
    OR T.city_tier IS DISTINCT FROM S.city_tier
    OR T.zip_code IS DISTINCT FROM S.zip_code
    OR T.active_flag IS DISTINCT FROM S.active_flag
)
THEN UPDATE SET
    T.city = S.city,
    T.state = S.state,
    T.state_code = S.state_code,
    T.is_union_territory = S.is_union_territory,
    T.capital_city_flag = S.capital_city_flag,
    T.city_tier = S.city_tier,
    T.zip_code = S.zip_code,
    T.active_flag = S.active_flag,
    T.modified_ts = S.modified_ts,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts

WHEN NOT MATCHED THEN INSERT (
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    created_ts,
    modified_ts,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
VALUES (
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    S.created_ts,
    S.modified_ts,
    S._stg_file_name,
    S._stg_file_load_ts,
    S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.
MERGE INTO CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM AS T
USING CLEAN_SCH.RESTAURANT_LOCATION_STM AS S
ON T.location_id = S.location_id
AND T.current_flag = TRUE
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.state_code IS NOT DISTINCT FROM S.state_code
AND T.is_union_territory IS NOT DISTINCT FROM S.is_union_territory
AND T.capital_city_flag IS NOT DISTINCT FROM S.capital_city_flag
AND T.city_tier IS NOT DISTINCT FROM S.city_tier
AND T.zip_code IS NOT DISTINCT FROM S.zip_code
AND T.active_flag IS NOT DISTINCT FROM S.active_flag

WHEN MATCHED
AND S.METADATA$ACTION = 'DELETE'
AND S.METADATA$ISUPDATE = TRUE
THEN UPDATE SET
    T.eff_end_dt = CURRENT_TIMESTAMP(),
    T.current_flag = FALSE

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = TRUE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
)

WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    restaurant_location_hk,
    location_id,
    city,
    state,
    state_code,
    is_union_territory,
    capital_city_flag,
    city_tier,
    zip_code,
    active_flag,
    eff_start_dt,
    eff_end_dt,
    current_flag
)
VALUES (
    HASH(S.location_id, S.city, S.state, S.state_code, S.is_union_territory, S.capital_city_flag,
        S.city_tier, S.zip_code, S.active_flag, CURRENT_TIMESTAMP()),
    S.location_id,
    S.city,
    S.state,
    S.state_code,
    S.is_union_territory,
    S.capital_city_flag,
    S.city_tier,
    S.zip_code,
    S.active_flag,
    CURRENT_TIMESTAMP(),
    NULL,
    TRUE
);

COMMIT;

-- Each source ID should have one clean row.
SELECT location_id, COUNT(*) AS record_count
FROM CLEAN_SCH.RESTAURANT_LOCATION
GROUP BY location_id
HAVING COUNT(*) > 1;

-- Each clean row should have one current dimension version.
SELECT C.location_id, COUNT(D.location_id) AS current_versions
FROM CLEAN_SCH.RESTAURANT_LOCATION C
LEFT JOIN CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM D
    ON C.location_id = D.location_id AND D.current_flag = TRUE
GROUP BY C.location_id
HAVING COUNT(D.location_id) <> 1;

SELECT restaurant_location_hk, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM
GROUP BY restaurant_location_hk
HAVING COUNT(*) > 1;

SELECT current_flag,
    COUNT(*) AS record_count FROM CONSUMPTION_SCH.RESTAURANT_LOCATION_DIM GROUP BY current_flag;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.LOCATION_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.RESTAURANT_LOCATION_STM;
