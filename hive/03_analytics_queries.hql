USE cloud_log_dw;

-- 1. Anomaly detection: hourly traffic spikes (Z-score > 2.0) and high error rates (> 12%)
INSERT OVERWRITE TABLE hourly_anomaly_alerts
WITH hourly_stats AS (
    SELECT
        log_hour,
        service_name,
        COUNT(*) AS request_count,
        SUM(is_error) AS error_count,
        ROUND(SUM(is_error) * 100.0 / COUNT(*), 2) AS error_rate_pct,
        ROUND(AVG(latency_ms), 2) AS avg_latency_ms
    FROM cloud_logs_orc
    GROUP BY log_hour, service_name
),
service_baseline AS (
    SELECT
        service_name,
        AVG(request_count) AS mean_req,
        STDDEV_POP(request_count) AS std_req
    FROM hourly_stats
    GROUP BY service_name
)
SELECT
    h.log_hour,
    h.service_name,
    h.request_count,
    h.error_count,
    h.error_rate_pct,
    h.avg_latency_ms,
    ROUND((h.request_count - b.mean_req) / NULLIF(b.std_req, 0), 2) AS z_score_req,
    CASE
        WHEN (h.request_count - b.mean_req) / NULLIF(b.std_req, 0) >= 2.0 AND h.error_rate_pct >= 12.0 THEN 'TRAFFIC_SPIKE_AND_ERRORS'
        WHEN (h.request_count - b.mean_req) / NULLIF(b.std_req, 0) >= 2.0 THEN 'TRAFFIC_BURST_ANOMALY'
        WHEN h.error_rate_pct >= 12.0 THEN 'ERROR_RATE_SURGE'
        WHEN h.avg_latency_ms >= 500.0 THEN 'LATENCY_DEGRADATION'
        ELSE 'NORMAL'
    END AS alert_reason
FROM hourly_stats h
JOIN service_baseline b
  ON h.service_name = b.service_name
ORDER BY h.log_hour, h.service_name;

-- 2. User behavior profiling across services
INSERT OVERWRITE TABLE user_behavior_profiles
SELECT
    user_id,
    COUNT(*) AS total_requests,
    SUM(is_error) AS failed_requests,
    ROUND(SUM(is_error) * 100.0 / COUNT(*), 2) AS error_rate_pct,
    ROUND(AVG(latency_ms), 2) AS avg_latency_ms,
    SUM(bytes_sent) AS total_bytes,
    COUNT(DISTINCT service_name) AS distinct_svcs,
    CASE
        WHEN COUNT(*) >= 500 OR (SUM(is_error) * 100.0 / COUNT(*)) >= 25.0 THEN 'suspicious_high_risk'
        WHEN COUNT(*) >= 150 THEN 'power_user'
        ELSE 'standard_user'
    END AS behavior_segment
FROM cloud_logs_orc
GROUP BY user_id;

-- 3. Failed requests breakdown (4xx vs 5xx) by service, endpoint, and status code
SELECT
    service_name,
    endpoint,
    status_code,
    region,
    COUNT(*) AS failure_count
FROM cloud_logs_orc
WHERE status_code >= 400
GROUP BY service_name, endpoint, status_code, region
ORDER BY failure_count DESC
LIMIT 50;

-- 4. Performance bottleneck diagnosis using exact/approximate latency percentiles
SELECT
    service_name,
    endpoint,
    region,
    COUNT(*) AS total_calls,
    ROUND(AVG(latency_ms), 2) AS avg_latency_ms,
    PERCENTILE_APPROX(latency_ms, 0.50) AS p50_latency_ms,
    PERCENTILE_APPROX(latency_ms, 0.95) AS p95_latency_ms,
    PERCENTILE_APPROX(latency_ms, 0.99) AS p99_latency_ms,
    MAX(latency_ms) AS max_latency_ms
FROM cloud_logs_orc
GROUP BY service_name, endpoint, region
ORDER BY p95_latency_ms DESC;
