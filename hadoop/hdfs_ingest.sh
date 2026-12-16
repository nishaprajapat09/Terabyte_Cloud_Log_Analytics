#!/usr/bin/env bash
set -euo pipefail

LOCAL_LOG_DIR="${1:-./data}"
HDFS_RAW_DIR="/data/cloud_logs/raw"
HDFS_MR_OUT="/data/cloud_logs/mr_output"
STREAMING_JAR="${HADOOP_HOME:-/opt/hadoop}/share/hadoop/tools/lib/hadoop-streaming.jar"

echo "Creating HDFS directories..."
hdfs dfs -mkdir -p "$HDFS_RAW_DIR"
hdfs dfs -mkdir -p "/data/cloud_logs/warehouse"

echo "Uploading cloud logs to HDFS..."
hdfs dfs -put -f "$LOCAL_LOG_DIR"/*.log "$HDFS_RAW_DIR"/

echo "Removing previous MapReduce output if present..."
hdfs dfs -rm -r -f "$HDFS_MR_OUT" || true

echo "Launching Hadoop Streaming MapReduce job..."
hadoop jar "$STREAMING_JAR" \
  -D mapreduce.job.name="CloudLogAnalytics_SinglePass" \
  -D mapreduce.job.reduces=8 \
  -files hadoop/mapper.py,hadoop/reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input "$HDFS_RAW_DIR/*.log" \
  -output "$HDFS_MR_OUT"

echo "MapReduce job completed. Output stored at $HDFS_MR_OUT"
