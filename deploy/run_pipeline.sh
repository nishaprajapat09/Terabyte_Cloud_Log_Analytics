#!/usr/bin/env bash
set -euo pipefail

echo "Step 1: Generating sample multi-service cloud logs if none exist..."
if [ ! -f data/cloud_access_sample.log ]; then
    python3 src/generate_logs.py --rows 50000 --out data/cloud_access_sample.log
fi

echo "Step 2: Ingesting logs to HDFS and running Hadoop Streaming MapReduce..."
bash hadoop/hdfs_ingest.sh data

echo "Step 3: Creating Hive warehouse tables and executing ETL + Analytics..."
beeline -u "jdbc:hive2://localhost:10000" -f hive/01_create_tables.hql
beeline -u "jdbc:hive2://localhost:10000" -f hive/02_etl_load.hql
beeline -u "jdbc:hive2://localhost:10000" -f hive/03_analytics_queries.hql

echo "Pipeline execution finished."
