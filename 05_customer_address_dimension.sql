-- Customer address dimension
-- Load the initial file, then day 1 and day 2.

-- Session context
USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA STAGE_SCH;

-- Raw values and file metadata
CREATE TABLE IF NOT EXISTS STAGE_SCH.CUSTOMERADDRESS (
    addressid TEXT,
    customerid TEXT,
    flatno TEXT,
    houseno TEXT,
    floor TEXT,
    building TEXT,
    landmark TEXT,
    locality TEXT,
    city TEXT,
    state TEXT,
    pincode TEXT,
    coordinates TEXT,
    primaryflag TEXT,
    addresstype TEXT,
    createddate TEXT,
    modifieddate TEXT,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Create the stream before loading any rows.
CREATE STREAM IF NOT EXISTS STAGE_SCH.CUSTOMERADDRESS_STM
    ON TABLE STAGE_SCH.CUSTOMERADDRESS
    APPEND_ONLY = TRUE;

-- Latest cleaned values
CREATE TABLE IF NOT EXISTS CLEAN_SCH.CUSTOMER_ADDRESS (
    customer_address_sk NUMBER AUTOINCREMENT PRIMARY KEY,
    address_id NUMBER NOT NULL,
    customer_id_fk STRING,
    flat_no STRING,
    house_no STRING,
    floor STRING,
    building STRING,
    landmark STRING,
    locality STRING,
    city STRING,
    state STRING,
    pincode STRING,
    coordinates STRING,
    primary_flag STRING,
    address_type STRING,
    created_date TIMESTAMP_TZ,
    modified_date TIMESTAMP_TZ,
    _stg_file_name STRING,
    _stg_file_load_ts TIMESTAMP_NTZ,
    _stg_file_md5 STRING,
    _copy_data_ts TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE STREAM IF NOT EXISTS CLEAN_SCH.CUSTOMER_ADDRESS_STM
    ON TABLE CLEAN_SCH.CUSTOMER_ADDRESS;

-- One row per historical version
CREATE TABLE IF NOT EXISTS CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM (
    customer_address_hk NUMBER PRIMARY KEY,
    address_id NUMBER NOT NULL,
    customer_id_fk STRING,
    flat_no STRING,
    house_no STRING,
    floor STRING,
    building STRING,
    landmark STRING,
    locality STRING,
    city STRING,
    state STRING,
    pincode STRING,
    coordinates STRING,
    primary_flag STRING,
    address_type STRING,
    eff_start_date TIMESTAMP_TZ,
    eff_end_date TIMESTAMP_TZ,
    is_current BOOLEAN
);

-- Initial load: customer_address_book_initial.csv

COPY INTO STAGE_SCH.CUSTOMERADDRESS (
    addressid, customerid, flatno, houseno, floor, building, landmark, locality, city, state,
    pincode, coordinates, primaryflag, addresstype, createddate, modifieddate, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        $10::TEXT, $11::TEXT, $12::TEXT, $13::TEXT, $14::TEXT, $15::TEXT, $16::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/initial/customer_address/customer_address_book_initial.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.CUSTOMER_ADDRESS AS T
USING (
    SELECT
        TRY_TO_NUMBER(addressid) AS address_id,
        customerid::STRING AS customer_id_fk,
        flatno::STRING AS flat_no,
        houseno::STRING AS house_no,
        floor::STRING AS floor,
        building::STRING AS building,
        landmark::STRING AS landmark,
        locality::STRING AS locality,
        city::STRING AS city,
        state::STRING AS state,
        pincode::STRING AS pincode,
        coordinates::STRING AS coordinates,
        primaryflag::STRING AS primary_flag,
        addresstype::STRING AS address_type,
        TRY_TO_TIMESTAMP_TZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_TZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMERADDRESS_STM
) AS S
ON T.address_id = S.address_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.flat_no IS DISTINCT FROM S.flat_no
    OR T.house_no IS DISTINCT FROM S.house_no
    OR T.floor IS DISTINCT FROM S.floor
    OR T.building IS DISTINCT FROM S.building
    OR T.landmark IS DISTINCT FROM S.landmark
    OR T.locality IS DISTINCT FROM S.locality
    OR T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.pincode IS DISTINCT FROM S.pincode
    OR T.coordinates IS DISTINCT FROM S.coordinates
    OR T.primary_flag IS DISTINCT FROM S.primary_flag
    OR T.address_type IS DISTINCT FROM S.address_type
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.flat_no = S.flat_no,
    T.house_no = S.house_no,
    T.floor = S.floor,
    T.building = S.building,
    T.landmark = S.landmark,
    T.locality = S.locality,
    T.city = S.city,
    T.state = S.state,
    T.pincode = S.pincode,
    T.coordinates = S.coordinates,
    T.primary_flag = S.primary_flag,
    T.address_type = S.address_type,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    address_id, customer_id_fk, flat_no, house_no, floor, building, landmark, locality, city, state,
    pincode, coordinates, primary_flag, address_type, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    S.created_date, S.modified_date, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM AS T
USING CLEAN_SCH.CUSTOMER_ADDRESS_STM AS S
ON T.address_id = S.address_id
AND T.is_current = TRUE
AND T.customer_id_fk IS NOT DISTINCT FROM S.customer_id_fk
AND T.flat_no IS NOT DISTINCT FROM S.flat_no
AND T.house_no IS NOT DISTINCT FROM S.house_no
AND T.floor IS NOT DISTINCT FROM S.floor
AND T.building IS NOT DISTINCT FROM S.building
AND T.landmark IS NOT DISTINCT FROM S.landmark
AND T.locality IS NOT DISTINCT FROM S.locality
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.pincode IS NOT DISTINCT FROM S.pincode
AND T.coordinates IS NOT DISTINCT FROM S.coordinates
AND T.primary_flag IS NOT DISTINCT FROM S.primary_flag
AND T.address_type IS NOT DISTINCT FROM S.address_type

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
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 1: day-01-customer-address-book.csv

COPY INTO STAGE_SCH.CUSTOMERADDRESS (
    addressid, customerid, flatno, houseno, floor, building, landmark, locality, city, state,
    pincode, coordinates, primaryflag, addresstype, createddate, modifieddate, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        $10::TEXT, $11::TEXT, $12::TEXT, $13::TEXT, $14::TEXT, $15::TEXT, $16::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer_address/day-01-customer-address-book.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.CUSTOMER_ADDRESS AS T
USING (
    SELECT
        TRY_TO_NUMBER(addressid) AS address_id,
        customerid::STRING AS customer_id_fk,
        flatno::STRING AS flat_no,
        houseno::STRING AS house_no,
        floor::STRING AS floor,
        building::STRING AS building,
        landmark::STRING AS landmark,
        locality::STRING AS locality,
        city::STRING AS city,
        state::STRING AS state,
        pincode::STRING AS pincode,
        coordinates::STRING AS coordinates,
        primaryflag::STRING AS primary_flag,
        addresstype::STRING AS address_type,
        TRY_TO_TIMESTAMP_TZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_TZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMERADDRESS_STM
) AS S
ON T.address_id = S.address_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.flat_no IS DISTINCT FROM S.flat_no
    OR T.house_no IS DISTINCT FROM S.house_no
    OR T.floor IS DISTINCT FROM S.floor
    OR T.building IS DISTINCT FROM S.building
    OR T.landmark IS DISTINCT FROM S.landmark
    OR T.locality IS DISTINCT FROM S.locality
    OR T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.pincode IS DISTINCT FROM S.pincode
    OR T.coordinates IS DISTINCT FROM S.coordinates
    OR T.primary_flag IS DISTINCT FROM S.primary_flag
    OR T.address_type IS DISTINCT FROM S.address_type
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.flat_no = S.flat_no,
    T.house_no = S.house_no,
    T.floor = S.floor,
    T.building = S.building,
    T.landmark = S.landmark,
    T.locality = S.locality,
    T.city = S.city,
    T.state = S.state,
    T.pincode = S.pincode,
    T.coordinates = S.coordinates,
    T.primary_flag = S.primary_flag,
    T.address_type = S.address_type,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    address_id, customer_id_fk, flat_no, house_no, floor, building, landmark, locality, city, state,
    pincode, coordinates, primary_flag, address_type, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    S.created_date, S.modified_date, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM AS T
USING CLEAN_SCH.CUSTOMER_ADDRESS_STM AS S
ON T.address_id = S.address_id
AND T.is_current = TRUE
AND T.customer_id_fk IS NOT DISTINCT FROM S.customer_id_fk
AND T.flat_no IS NOT DISTINCT FROM S.flat_no
AND T.house_no IS NOT DISTINCT FROM S.house_no
AND T.floor IS NOT DISTINCT FROM S.floor
AND T.building IS NOT DISTINCT FROM S.building
AND T.landmark IS NOT DISTINCT FROM S.landmark
AND T.locality IS NOT DISTINCT FROM S.locality
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.pincode IS NOT DISTINCT FROM S.pincode
AND T.coordinates IS NOT DISTINCT FROM S.coordinates
AND T.primary_flag IS NOT DISTINCT FROM S.primary_flag
AND T.address_type IS NOT DISTINCT FROM S.address_type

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
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Day 2: day-02-customer-address-book.csv

COPY INTO STAGE_SCH.CUSTOMERADDRESS (
    addressid, customerid, flatno, houseno, floor, building, landmark, locality, city, state,
    pincode, coordinates, primaryflag, addresstype, createddate, modifieddate, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
FROM (
    SELECT
        $1::TEXT, $2::TEXT, $3::TEXT, $4::TEXT, $5::TEXT, $6::TEXT, $7::TEXT, $8::TEXT, $9::TEXT,
        $10::TEXT, $11::TEXT, $12::TEXT, $13::TEXT, $14::TEXT, $15::TEXT, $16::TEXT,
        METADATA$FILENAME,
        METADATA$FILE_LAST_MODIFIED,
        METADATA$FILE_CONTENT_KEY,
        CURRENT_TIMESTAMP()
    FROM @STAGE_SCH.CSV_STG/delta/customer_address/day-02-customer-address-book.csv
)
FILE_FORMAT = (FORMAT_NAME = 'STAGE_SCH.CSV_FILE_FORMAT')
ON_ERROR = ABORT_STATEMENT;

COMMIT;

-- Apply source changes to the clean table.

MERGE INTO CLEAN_SCH.CUSTOMER_ADDRESS AS T
USING (
    SELECT
        TRY_TO_NUMBER(addressid) AS address_id,
        customerid::STRING AS customer_id_fk,
        flatno::STRING AS flat_no,
        houseno::STRING AS house_no,
        floor::STRING AS floor,
        building::STRING AS building,
        landmark::STRING AS landmark,
        locality::STRING AS locality,
        city::STRING AS city,
        state::STRING AS state,
        pincode::STRING AS pincode,
        coordinates::STRING AS coordinates,
        primaryflag::STRING AS primary_flag,
        addresstype::STRING AS address_type,
        TRY_TO_TIMESTAMP_TZ(createddate) AS created_date,
        TRY_TO_TIMESTAMP_TZ(modifieddate) AS modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts
    FROM STAGE_SCH.CUSTOMERADDRESS_STM
) AS S
ON T.address_id = S.address_id
WHEN MATCHED AND (
    T.customer_id_fk IS DISTINCT FROM S.customer_id_fk
    OR T.flat_no IS DISTINCT FROM S.flat_no
    OR T.house_no IS DISTINCT FROM S.house_no
    OR T.floor IS DISTINCT FROM S.floor
    OR T.building IS DISTINCT FROM S.building
    OR T.landmark IS DISTINCT FROM S.landmark
    OR T.locality IS DISTINCT FROM S.locality
    OR T.city IS DISTINCT FROM S.city
    OR T.state IS DISTINCT FROM S.state
    OR T.pincode IS DISTINCT FROM S.pincode
    OR T.coordinates IS DISTINCT FROM S.coordinates
    OR T.primary_flag IS DISTINCT FROM S.primary_flag
    OR T.address_type IS DISTINCT FROM S.address_type
)
THEN UPDATE SET
    T.customer_id_fk = S.customer_id_fk,
    T.flat_no = S.flat_no,
    T.house_no = S.house_no,
    T.floor = S.floor,
    T.building = S.building,
    T.landmark = S.landmark,
    T.locality = S.locality,
    T.city = S.city,
    T.state = S.state,
    T.pincode = S.pincode,
    T.coordinates = S.coordinates,
    T.primary_flag = S.primary_flag,
    T.address_type = S.address_type,
    T.created_date = S.created_date,
    T.modified_date = S.modified_date,
    T._stg_file_name = S._stg_file_name,
    T._stg_file_load_ts = S._stg_file_load_ts,
    T._stg_file_md5 = S._stg_file_md5,
    T._copy_data_ts = S._copy_data_ts
WHEN NOT MATCHED THEN INSERT (
    address_id, customer_id_fk, flat_no, house_no, floor, building, landmark, locality, city, state,
    pincode, coordinates, primary_flag, address_type, created_date, modified_date, _stg_file_name,
    _stg_file_load_ts, _stg_file_md5, _copy_data_ts
)
VALUES (
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    S.created_date, S.modified_date, S._stg_file_name, S._stg_file_load_ts, S._stg_file_md5,
    S._copy_data_ts
);

COMMIT;

-- Expire old versions and insert their replacements.

MERGE INTO CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM AS T
USING CLEAN_SCH.CUSTOMER_ADDRESS_STM AS S
ON T.address_id = S.address_id
AND T.is_current = TRUE
AND T.customer_id_fk IS NOT DISTINCT FROM S.customer_id_fk
AND T.flat_no IS NOT DISTINCT FROM S.flat_no
AND T.house_no IS NOT DISTINCT FROM S.house_no
AND T.floor IS NOT DISTINCT FROM S.floor
AND T.building IS NOT DISTINCT FROM S.building
AND T.landmark IS NOT DISTINCT FROM S.landmark
AND T.locality IS NOT DISTINCT FROM S.locality
AND T.city IS NOT DISTINCT FROM S.city
AND T.state IS NOT DISTINCT FROM S.state
AND T.pincode IS NOT DISTINCT FROM S.pincode
AND T.coordinates IS NOT DISTINCT FROM S.coordinates
AND T.primary_flag IS NOT DISTINCT FROM S.primary_flag
AND T.address_type IS NOT DISTINCT FROM S.address_type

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
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
)

-- Insert the first version.
WHEN NOT MATCHED
AND S.METADATA$ACTION = 'INSERT'
AND S.METADATA$ISUPDATE = FALSE
THEN INSERT (
    customer_address_hk, address_id, customer_id_fk, flat_no, house_no, floor, building, landmark,
    locality, city, state, pincode, coordinates, primary_flag, address_type, eff_start_date,
    eff_end_date, is_current
)
VALUES (
    HASH(S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
        S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
        CURRENT_TIMESTAMP()),
    S.address_id, S.customer_id_fk, S.flat_no, S.house_no, S.floor, S.building, S.landmark,
    S.locality, S.city, S.state, S.pincode, S.coordinates, S.primary_flag, S.address_type,
    CURRENT_TIMESTAMP(), NULL, TRUE
);

COMMIT;

-- Duplicate source IDs; should return no rows.
SELECT address_id, COUNT(*) AS record_count
FROM CLEAN_SCH.CUSTOMER_ADDRESS
GROUP BY address_id
HAVING COUNT(*) > 1;

-- Missing or duplicate current versions; should return no rows.
SELECT C.address_id, COUNT(D.address_id) AS current_versions
FROM CLEAN_SCH.CUSTOMER_ADDRESS C
LEFT JOIN CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM D
    ON C.address_id = D.address_id AND D.is_current = TRUE
GROUP BY C.address_id
HAVING COUNT(D.address_id) <> 1;

SELECT is_current, COUNT(*) AS record_count
FROM CONSUMPTION_SCH.CUSTOMER_ADDRESS_DIM
GROUP BY is_current;

SELECT COUNT(*) AS pending_raw_records FROM STAGE_SCH.CUSTOMERADDRESS_STM;

SELECT COUNT(*) AS pending_clean_records FROM CLEAN_SCH.CUSTOMER_ADDRESS_STM;
