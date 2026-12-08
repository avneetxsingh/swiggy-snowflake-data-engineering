-- List the starting files
LIST @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/;

-- List the files for later updates
LIST @SWIGGY_DB.STAGE_SCH.CSV_STG/delta/;

-- Check the first location file
LIST @SWIGGY_DB.STAGE_SCH.CSV_STG/initial/location/;
