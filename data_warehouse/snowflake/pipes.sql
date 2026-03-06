-- Snowpipe: Automatic Continuous Ingestion from S3
-- Triggered by S3 event notifications via SQS

USE DATABASE UBER_ANALYTICS;
USE SCHEMA RAW;

-- ============================================================
-- FILE FORMATS
-- ============================================================
CREATE OR REPLACE FILE FORMAT parquet_format
    TYPE = 'PARQUET'
    COMPRESSION = 'SNAPPY';

CREATE OR REPLACE FILE FORMAT json_format
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
    DATE_FORMAT = 'AUTO'
    TIMESTAMP_FORMAT = 'AUTO';

-- ============================================================
-- SNOWPIPES
-- ============================================================

-- Pipe for streaming ride events (Firehose → S3 → Snowpipe)
CREATE OR REPLACE PIPE ride_events_pipe
    AUTO_INGEST = TRUE
    AWS_SNS_TOPIC = 'arn:aws:sns:us-east-1:ACCOUNT_ID:uber-de-s3-notifications'
AS
COPY INTO RAW.fact_rides
FROM @gold_stage/fact_rides/
FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- Pipe for driver dimension updates
CREATE OR REPLACE PIPE driver_dim_pipe
    AUTO_INGEST = TRUE
AS
COPY INTO RAW.dim_drivers
FROM @gold_stage/dim_drivers/
FILE_FORMAT = (FORMAT_NAME = 'parquet_format')
MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

-- ============================================================
-- PIPE MANAGEMENT QUERIES
-- ============================================================

-- Check pipe status
SELECT SYSTEM$PIPE_STATUS('ride_events_pipe');
SELECT SYSTEM$PIPE_STATUS('driver_dim_pipe');

-- View pipe history
SELECT *
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
    TABLE_NAME => 'RAW.FACT_RIDES',
    START_TIME => DATEADD(HOURS, -24, CURRENT_TIMESTAMP())
))
ORDER BY LAST_LOAD_TIME DESC;

-- Refresh pipe (manual trigger)
ALTER PIPE ride_events_pipe REFRESH;

-- ============================================================
-- STREAM FOR CDC (Change Data Capture)
-- ============================================================
CREATE OR REPLACE STREAM fact_rides_stream
    ON TABLE RAW.fact_rides
    APPEND_ONLY = TRUE;

-- Task to process new records from stream
CREATE OR REPLACE TASK process_new_rides
    WAREHOUSE = UBER_DE_WH
    SCHEDULE = '5 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('fact_rides_stream')
AS
    INSERT INTO ANALYTICS.fact_rides_latest
    SELECT * FROM fact_rides_stream;

ALTER TASK process_new_rides RESUME;
