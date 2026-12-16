USE cloud_log_dw;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET hive.enforce.bucketing=true;
SET hive.exec.max.dynamic.partitions=2000;
SET hive.exec.max.dynamic.partitions.pernode=500;
SET hive.vectorized.execution.enabled=true;
SET hive.vectorized.execution.reduce.enabled=true;

INSERT OVERWRITE TABLE cloud_logs_orc PARTITION (log_date, service_name)
SELECT
    CAST(REGEXP_REPLACE(REGEXP_REPLACE(log_ts, 'T', ' '), 'Z', '') AS TIMESTAMP) AS log_ts,
    SUBSTR(log_ts, 1, 13) AS log_hour,
    client_ip,
    user_id,
    http_method,
    endpoint,
    status_code,
    latency_ms,
    bytes_sent,
    region,
    user_agent,
    CASE WHEN status_code >= 400 THEN 1 ELSE 0 END AS is_error,
    SUBSTR(log_ts, 1, 10) AS log_date,
    service_name
FROM raw_cloud_logs
WHERE log_ts IS NOT NULL
  AND status_code IS NOT NULL;
