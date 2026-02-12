''' Create raw Arrivals table for snowflake UI to load in'''

-- 1. Create stage (where CSVs will be uploaded)
CREATE OR REPLACE STAGE nzlomke70593.arrivals_stage
FILE_FORMAT = (
  TYPE = 'CSV',
  SKIP_HEADER = 1,
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
);

-- 2. Create table
CREATE OR REPLACE TABLE nzlomke70593.raw_arrivals (
    "Carrier Code" STRING,
    "Date (MM/DD/YYYY)" DATE,
    "Flight Number" INTEGER,
    "Tail Number" STRING,
    "Origin Airport" STRING,
    "Scheduled Arrival Time" TIME,
    "Actual Arrival Time" TIME,
    "Scheduled Elapsed Time (Minutes)" INTEGER,
    "Actual Elapsed Time (Minutes)" INTEGER,
    "Arrival Delay (Minutes)" INTEGER,
    "Wheels-on Time" TIME,
    "Taxi-In time (Minutes)" INTEGER,
    "Delay Carrier (Minutes)" INTEGER,
    "Delay Weather (Minutes)" INTEGER,
    "Delay National Aviation System (Minutes)" INTEGER,
    "Delay Security (Minutes)" INTEGER,
    "Delay Late Aircraft Arrival (Minutes)" INTEGER
);

-- 3. Load CSVs from the stage
COPY INTO nzlomke70593.raw_arrivals
FROM @nzlomke70593.arrivals_stage
ON_ERROR = 'CONTINUE';
