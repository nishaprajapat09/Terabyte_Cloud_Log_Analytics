# Terabyte-Scale Cloud Log Analytics Platform

A Hadoop and Apache Hive big data analytics platform that ingests large-scale cloud and microservice access logs, detects traffic and error anomalies, profiles user behavior, tracks 4xx/5xx request failures, and diagnoses endpoint latency bottlenecks.

**Student:** Nisha | **Registration No:** 12400519 | **Roll No:** RK4EM002A02

## Architecture
1. **HDFS Ingestion Layer (`hadoop/hdfs_ingest.sh`):** Stages raw cloud access logs under `/data/cloud_logs/raw` in HDFS.
2. **Single-Pass Hadoop Streaming MapReduce (`hadoop/mapper.py`, `hadoop/reducer.py`):** Parses raw log lines with malformed-row counters and aggregates hourly service metrics, per-user behavior profiles, endpoint P95/P99 latencies, and IP burst patterns.
3. **Apache Hive Data Warehouse (`hive/01_create_tables.hql`, `02_etl_load.hql`, `03_analytics_queries.hql`):** Maps raw logs with `RegexSerDe`, transforms them into Snappy-compressed ORC tables partitioned by `(log_date, service_name)` and bucketed into 16 buckets by `user_id`, and executes Z-score anomaly detection and percentile latency queries.
4. **Portable Cluster Deployment (`docker-compose.yml`, `deploy/run_pipeline.sh`):** Standard multi-container Hadoop + HiveServer2 setup for immediate cluster deployment.
5. **Local Verification & Dashboard (`src/`, `tests/`, `dashboard.py`):** Zero-Hadoop local pipeline verification using Unix pipes and SQLite, plus a Streamlit + Plotly dashboard.

## Project Structure
```text
Terabyte_Cloud_Log_Analytics/
├── hadoop/
│   ├── mapper.py                   # Hadoop Streaming Mapper
│   ├── reducer.py                  # Hadoop Streaming Reducer (with P95/P99 & segmentation)
│   └── hdfs_ingest.sh              # HDFS upload & hadoop-streaming job launcher
├── hive/
│   ├── 01_create_tables.hql        # External RegexSerDe table & ORC partitioned/bucketed DW
│   ├── 02_etl_load.hql             # Dynamic partitioning ETL load
│   └── 03_analytics_queries.hql    # Anomaly Z-score, user profiling, failure & latency HiveQL
├── deploy/
│   ├── hadoop.env                  # Hadoop/Hive environment settings
│   └── run_pipeline.sh             # End-to-end cluster pipeline script
├── src/
│   ├── generate_logs.py            # Realistic 60,000-row multi-service cloud log generator
│   └── run_local_analytics.py      # Local MapReduce pipe + SQLite Hive-parity runner + charts
├── tests/
│   └── test_pipeline.py            # Unit and end-to-end MapReduce streaming tests
├── charts/                         # Analytics charts, DFD, and pipeline flowchart
├── output/                         # Generated CSVs and MapReduce TSV output
├── report/                         # LPU Capstone Project Report (.docx & .pdf)
├── dashboard.py                    # Interactive Streamlit + Plotly dashboard
└── docker-compose.yml              # Portable Hadoop + Hive deployment stack
```

## Deploying on a Hadoop / Hive Cluster (Docker)
```bash
docker compose up -d
docker exec -it cloudlog-namenode bash /workspace/deploy/run_pipeline.sh
```

## Local Verification (Without Installing Hadoop/Hive)
```bash
# 1. Generate synthetic cloud access logs (60,000 events + 2 malformed test rows)
python3 src/generate_logs.py --rows 60000

# 2. Run the Hadoop Streaming MapReduce pipeline via Unix pipes + generate charts
python3 src/run_local_analytics.py

# 3. Run automated unit & integration tests
python3 -m unittest discover -s tests -v

# 4. Launch the interactive dashboard
streamlit run dashboard.py
```

## Key Verified Findings (60,000-Event Sample Run)
- **Anomalies Detected:**
  - `09:00 UTC` (`auth-service`): `2,698` requests, `71.20%` error rate (`Z = 4.25`) — brute-force auth scan.
  - `14:00 UTC` (`search-api`): `5,763` requests, `52.37%` error rate (`Z = 4.60`) — automated bot burst from `185.220.101.x`.
  - `17:00 UTC` (`payment-gateway`): `3,907` requests, `60.20%` error rate, `1,493.80 ms` avg latency (`Z = 4.49`) — 5xx gateway outage.
- **User Segments:** `449` standard users, `34` power users, `9` suspicious high-risk accounts.
- **Performance Bottlenecks:** `payment-gateway` `/api/v1/pay` (`P95 ~2,381–2,472 ms`) and `storage-cdn` `/api/v1/files` in `ap-south-1` (`P95 = 983.0 ms` vs `~182 ms` in other regions).
