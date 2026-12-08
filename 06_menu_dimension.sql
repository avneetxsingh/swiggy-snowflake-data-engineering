-- Menu dimension
-- Load the initial file, then day 1 and day 2.

-- Session context
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw values and file metadata
CREATE TABLE IF NOT EXISTS STAGE_SCH.MENU (
    menuid TEXT,
    restaurantid TEXT,
    itemname TEXT,
    description TEXT,
    price TEXT,
    category TEXT,
    availability TEXT,
    itemtype TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Create the stream before loading any rows.
CREATE STREAM IF NOT EXISTS STAGE_SCH.MENU_STM
    ON TABLE STAGE_SCH.MENU
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.MENU (
    menu_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    menu_id NUMBER NOT NULL,
    restaurant_id_fk NUMBER,
    item_name STRING NOT NULL,
    description STRING NOT NULL,
    price NUMBER(10,2) NOT NULL,
    category STRING,
    availability BOOLEAN,
    item_type STRING,
    created_dt TIMESTAMP_NTZ,
    modified_dt TIMESTAMP_NTZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.MENU_STM
    ON TABLE CLEAN_SCH.MENU;

-- One row per historical version
CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.MENU_DIM (
    menu_dim_hk NUMBER PRIMARY KEY,
    menu_id NUMBER NOT NULL,
    restaurant_id_fk NUMBER,
    item_name STRING NOT NULL,
    description STRING NOT NULL,
    price NUMBER(10,2) NOT NULL,
    category STRING,
    availability BOOLEAN,
    item_type STRING,
    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);

-- Initial load: menu-initial-load.csv

COPY INTO STAGE_SCH.MENU (
    menuid, restaurantid, itemname, description, price, category, availability, itemtype,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/menu/menu-initial-load.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.MENU AS T
USING (
    SELECT
        TRY_TO_NUMBER(menuid) AS menu_id,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        itemname::STRING AS item_name,
        description::STRING AS description,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        category::STRING AS category,
        TRY_TO_BOOLEAN(availability) AS availability,
        itemtype::STRING AS item_type,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.MENU_STM
) AS S
ON T.menu_id = S.menu_id
WHEN MATCHED AND (
    T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.item_name IS DISTINCT FROM S.item_name
    OR T.description IS DISTINCT FROM S.description
    OR T.price IS DISTINCT FROM S.price
    OR T.category IS DISTINCT FROM S.category
    OR T.availability IS DISTINCT FROM S.availability
    OR T.item_type IS DISTINCT FROM S.item_type
)
THEN UPDATE SET
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.item_name = S.item_name,
    T.description = S.description,
    T.price = S.price,
    T.category = S.category,
    T.availability = S.availability,
    T.item_type = S.item_type,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    menu_id, restaurant_id_fk, item_name, description, price, category, availability, item_type,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.MENU_DIM AS T
USING CLEAN_SCH.MENU_STM AS S
ON T.menu_id = S.menu_id
AND T.is_current = TRUE
AND T.restaurant_id_fk IS NOT DISTINCT FROM S.restaurant_id_fk
AND T.item_name IS NOT DISTINCT FROM S.item_name
AND T.description IS NOT DISTINCT FROM S.description
AND T.price IS NOT DISTINCT FROM S.price
AND T.category IS NOT DISTINCT FROM S.category
AND T.availability IS NOT DISTINCT FROM S.availability
AND T.item_type IS NOT DISTINCT FROM S.item_type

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
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 1: day-01-menu-data.csv

COPY INTO STAGE_SCH.MENU (
    menuid, restaurantid, itemname, description, price, category, availability, itemtype,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/menu/day-01-menu-data.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.MENU AS T
USING (
    SELECT
        TRY_TO_NUMBER(menuid) AS menu_id,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        itemname::STRING AS item_name,
        description::STRING AS description,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        category::STRING AS category,
        TRY_TO_BOOLEAN(availability) AS availability,
        itemtype::STRING AS item_type,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.MENU_STM
) AS S
ON T.menu_id = S.menu_id
WHEN MATCHED AND (
    T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.item_name IS DISTINCT FROM S.item_name
    OR T.description IS DISTINCT FROM S.description
    OR T.price IS DISTINCT FROM S.price
    OR T.category IS DISTINCT FROM S.category
    OR T.availability IS DISTINCT FROM S.availability
    OR T.item_type IS DISTINCT FROM S.item_type
)
THEN UPDATE SET
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.item_name = S.item_name,
    T.description = S.description,
    T.price = S.price,
    T.category = S.category,
    T.availability = S.availability,
    T.item_type = S.item_type,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    menu_id, restaurant_id_fk, item_name, description, price, category, availability, item_type,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.MENU_DIM AS T
USING CLEAN_SCH.MENU_STM AS S
ON T.menu_id = S.menu_id
AND T.is_current = TRUE
AND T.restaurant_id_fk IS NOT DISTINCT FROM S.restaurant_id_fk
AND T.item_name IS NOT DISTINCT FROM S.item_name
AND T.description IS NOT DISTINCT FROM S.description
AND T.price IS NOT DISTINCT FROM S.price
AND T.category IS NOT DISTINCT FROM S.category
AND T.availability IS NOT DISTINCT FROM S.availability
AND T.item_type IS NOT DISTINCT FROM S.item_type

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
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 2: day-02-menu-data.csv

COPY INTO STAGE_SCH.MENU (
    menuid, restaurantid, itemname, description, price, category, availability, itemtype,
    createddate, modifieddate, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT, $10::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/menu/day-02-menu-data.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.MENU AS T
USING (
    SELECT
        TRY_TO_NUMBER(menuid) AS menu_id,
        TRY_TO_NUMBER(restaurantid) AS restaurant_id_fk,
        itemname::STRING AS item_name,
        description::STRING AS description,
        TRY_TO_DECIMAL(price, 10, 2) AS price,
        category::STRING AS category,
        TRY_TO_BOOLEAN(availability) AS availability,
        itemtype::STRING AS item_type,
        TRY_TO_TIMESTAMP_NTZ(createddate) AS created_dt,
        TRY_TO_TIMESTAMP_NTZ(modifieddate) AS modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.MENU_STM
) AS S
ON T.menu_id = S.menu_id
WHEN MATCHED AND (
    T.restaurant_id_fk IS DISTINCT FROM S.restaurant_id_fk
    OR T.item_name IS DISTINCT FROM S.item_name
    OR T.description IS DISTINCT FROM S.description
    OR T.price IS DISTINCT FROM S.price
    OR T.category IS DISTINCT FROM S.category
    OR T.availability IS DISTINCT FROM S.availability
    OR T.item_type IS DISTINCT FROM S.item_type
)
THEN UPDATE SET
    T.restaurant_id_fk = S.restaurant_id_fk,
    T.item_name = S.item_name,
    T.description = S.description,
    T.price = S.price,
    T.category = S.category,
    T.availability = S.availability,
    T.item_type = S.item_type,
    T.created_dt = S.created_dt,
    T.modified_dt = S.modified_dt,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    menu_id, restaurant_id_fk, item_name, description, price, category, availability, item_type,
    created_dt, modified_dt, _stg_file_name, _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type, S.created_dt, S.modified_dt, S._stg_file_name, S._stg_file_load_ts,
    S._stg_file_md5, S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.MENU_DIM AS T
USING CLEAN_SCH.MENU_STM AS S
ON T.menu_id = S.menu_id
AND T.is_current = TRUE
AND T.restaurant_id_fk IS NOT DISTINCT FROM S.restaurant_id_fk
AND T.item_name IS NOT DISTINCT FROM S.item_name
AND T.description IS NOT DISTINCT FROM S.description
AND T.price IS NOT DISTINCT FROM S.price
AND T.category IS NOT DISTINCT FROM S.category
AND T.availability IS NOT DISTINCT FROM S.availability
AND T.item_type IS NOT DISTINCT FROM S.item_type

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
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    menu_dim_hk, menu_id, restaurant_id_fk, item_name, description, price, category, availability,
    item_type, eff_start_date, eff_end_date, is_current
)
VALUES (
    HASH(S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category,
        S.availability, S.item_type, CURRENT_TIMESTAMP()),
    S.menu_id, S.restaurant_id_fk, S.item_name, S.description, S.price, S.category, S.availability,
    S.item_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT menu_id, COUNT(*) AS record_count
FROM CLEAN_SCH.MENU
GROUP BY menu_id
HAVING COUNT(*) > 1;

-- Missing or duplicate current versions; should return no rows.
SELECT C.menu_id, COUNT(D.menu_id) AS current_versions
FROM CLEAN_SCH.MENU C
LEFT JOIN CONSUMPTION_SCH.MENU_DIM D
    ON C.menu_id = D.menu_id AND D.is_current = TRUE
GROUP BY C.menu_id
HAVING COUNT(D.menu_id) <> 1;

SELECT is_current, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.MENU_DIM
GROUP BY is_current;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.MENU_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.MENU_STM;
