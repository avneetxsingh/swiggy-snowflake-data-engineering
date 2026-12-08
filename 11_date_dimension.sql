-- Date dimension
-- Generate calendar dates across the sample order range.

USE ROLE SYSADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE SWIGGY_DB;
USE SCHEMA CONSUMPTION_SCH;

CREATE TABLE IF NOT EXISTS DATE_DIM (
    date_dim_hk NUMBER PRIMARY KEY,
    calendar_date DATE NOT NULL UNIQUE,
    year NUMBER,
    quarter NUMBER,
    month NUMBER,
    week NUMBER,
    day_of_year NUMBER,
    day_of_week NUMBER,
    day_of_the_month NUMBER,
    day_name STRING
);

-- ROW_NUMBER gives consecutive offsets, starting at zero.
-- 10,000 offsets cover the sample range; dates beyond the last order are excluded.
MERGE INTO DATE_DIM AS T
USING (
    WITH bounds AS (
        SELECT MIN(order_date::DATE) AS first_date,
               MAX(order_date::DATE) AS last_date
        FROM CLEAN_SCH.ORDERS
    ), offsets AS (
        SELECT ROW_NUMBER() OVER (ORDER BY SEQ4()) - 1 AS day_offset
        FROM TABLE(GENERATOR(ROWCOUNT => 10000))
    ), dates AS (
        SELECT DATEADD('day', day_offset, first_date)::DATE AS calendar_date
        FROM bounds CROSS JOIN offsets
        WHERE day_offset <= DATEDIFF('day', first_date, last_date)
    )
    SELECT HASH(calendar_date) AS date_dim_hk,
           calendar_date,
           YEAR(calendar_date) AS year,
           QUARTER(calendar_date) AS quarter,
           MONTH(calendar_date) AS month,
           WEEKISO(calendar_date) AS week,
           DAYOFYEAR(calendar_date) AS day_of_year,
           DAYOFWEEKISO(calendar_date) AS day_of_week,
           DAYOFMONTH(calendar_date) AS day_of_the_month,
           DAYNAME(calendar_date) AS day_name
    FROM dates
) AS S
ON T.calendar_date = S.calendar_date
WHEN NOT MATCHED THEN INSERT (
    date_dim_hk, calendar_date, year, quarter, month, week,
    day_of_year, day_of_week, day_of_the_month, day_name
)
VALUES (
    S.date_dim_hk, S.calendar_date, S.year, S.quarter, S.month, S.week,
    S.day_of_year, S.day_of_week, S.day_of_the_month, S.day_name
);

-- Check coverage and duplicate dates.
SELECT MIN(calendar_date) AS first_date, MAX(calendar_date) AS last_date,
       COUNT(*) AS calendar_days
FROM DATE_DIM;

SELECT calendar_date, COUNT(*) AS record_count
FROM DATE_DIM
GROUP BY calendar_date
HAVING COUNT(*) > 1;

-- Orders missing a calendar date; should return no rows.
SELECT O.order_id
FROM CLEAN_SCH.ORDERS O
LEFT JOIN DATE_DIM D ON O.order_date::DATE = D.calendar_date
WHERE D.calendar_date IS NULL;
