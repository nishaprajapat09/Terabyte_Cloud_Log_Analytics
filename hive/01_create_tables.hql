CREATE DATABASE IF NOT EXISTS cloud_log_dw;
USE cloud_log_dw;

-- Raw external staging table mapped directly over HDFS log files
CREATE EXTERNAL TABLE IF NOT EXISTS raw_cloud_logs (
    log_ts       STRING,
    client_ip    STRING,
    user_id      STRING,
    service_name STRING,
    http_method  STRING,
    endpoint     STRING,
    status_code  INT,
    latency_ms   INT,
    bytes_sent   BIGINT,
    region       STRING,
    user_agent   STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
    "input.regex" = "^([^ ]+) ([^ ]+) ([^ ]+) ([^ ]+) ([^ ]+) ([^ ]+) ([0-9]+) ([0-9]+) ([0-9]+) ([^ ]+) ([^ ]+)$"
)
STORED AS TEXTFILE
LOCATION '/data/cloud_logs/raw';

-- Partitioned and bucketed ORC warehouse table for terabyte-scale queries
CREATE TABLE IF NOT EXISTS cloud_logs_orc (
    log_ts       TIMESTAMP,
    log_hour     STRING,
    client_ip    STRING,
    user_id      STRING,
    http_method  STRING,
    endpoint     STRING,
    status_code  INT,
    latency_ms   INT,
    bytes_sent   BIGINT,
    region       STRING,
    user_agent   STRING,
    is_error     TINYINT
)
PARTITIONED BY (log_date STRING, service_name STRING)
CLUSTERED BY (user_id) INTO 16 BUCKETS
STORED AS ORC
TBLPROPERTIES ("orc.compress"="SNAPPY");

-- Downstream analytics summary tables
CREATE TABLE IF NOT EXISTS hourly_anomaly_alerts (
    log_hour       STRING,
    service_name   STRING,
    request_count  BIGINT,
    error_count    BIGINT,
    error_rate_pct DOUBLE,
    avg_latency_ms DOUBLE,
    z_score_req    DOUBLE,
    alert_reason   STRING
)
STORED AS ORC;

CREATE TABLE IF NOT EXISTS user_behavior_profiles (
    user_id          STRING,
    total_requests   BIGINT,
    failed_requests  BIGINT,
    error_rate_pct   DOUBLE,
    avg_latency_ms   DOUBLE,
    total_bytes      BIGINT,
    distinct_svcs    INT,
    behavior_segment STRING
)
STORED AS ORC;
