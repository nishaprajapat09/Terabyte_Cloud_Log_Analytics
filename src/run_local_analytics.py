#!/usr/bin/env python3
import os
import subprocess
import sqlite3
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import seaborn as sns

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOG_PATH = os.path.join(BASE_DIR, "data", "cloud_access_sample.log")
MAPPER_PATH = os.path.join(BASE_DIR, "hadoop", "mapper.py")
REDUCER_PATH = os.path.join(BASE_DIR, "hadoop", "reducer.py")
OUTPUT_DIR = os.path.join(BASE_DIR, "output")
CHARTS_DIR = os.path.join(BASE_DIR, "charts")


def run_streaming_mapreduce(log_path, out_tsv):
    cmd = f'LC_ALL=C python3 "{MAPPER_PATH}" < "{log_path}" | LC_ALL=C sort | python3 "{REDUCER_PATH}" > "{out_tsv}"'
    proc = subprocess.run(cmd, shell=True, capture_output=True, text=True, check=True)
    if proc.stderr.strip():
        print("MapReduce stderr counters:")
        print(proc.stderr.strip())


def parse_mr_outputs(tsv_path):
    hour_rows, user_rows, endpoint_rows, ip_rows = [], [], [], []
    with open(tsv_path, "r") as f:
        for line in f:
            parts = line.rstrip("\n").split("\t")
            tag = parts[0]
            if tag == "HOUR":
                hour_rows.append({
                    "log_hour": parts[1],
                    "service_name": parts[2],
                    "request_count": int(parts[3]),
                    "err_4xx": int(parts[4]),
                    "err_5xx": int(parts[5]),
                    "error_rate_pct": float(parts[6]),
                    "avg_latency_ms": float(parts[7]),
                    "max_latency_ms": int(parts[8]),
                    "total_bytes": int(parts[9]),
                })
            elif tag == "USER":
                user_rows.append({
                    "user_id": parts[1],
                    "total_requests": int(parts[2]),
                    "failed_requests": int(parts[3]),
                    "error_rate_pct": float(parts[4]),
                    "avg_latency_ms": float(parts[5]),
                    "total_bytes": int(parts[6]),
                    "distinct_services": int(parts[7]),
                    "behavior_segment": parts[8],
                })
            elif tag == "ENDPOINT":
                endpoint_rows.append({
                    "service_name": parts[1],
                    "endpoint": parts[2],
                    "region": parts[3],
                    "total_calls": int(parts[4]),
                    "err_4xx": int(parts[5]),
                    "err_5xx": int(parts[6]),
                    "error_rate_pct": float(parts[7]),
                    "avg_latency_ms": float(parts[8]),
                    "p95_latency_ms": float(parts[9]),
                    "p99_latency_ms": float(parts[10]),
                })
            elif tag == "IP":
                ip_rows.append({
                    "client_ip": parts[1],
                    "log_hour": parts[2],
                    "request_count": int(parts[3]),
                    "error_count": int(parts[4]),
                    "auth_fail_count": int(parts[5]),
                    "error_rate_pct": float(parts[6]),
                    "is_burst": int(parts[7]),
                })

    hour_df = pd.DataFrame(hour_rows)
    # apply the HiveQL Z-score + threshold anomaly classification
    svc_stats = hour_df.groupby("service_name")["request_count"].agg(["mean", "std"]).reset_index()
    svc_stats.columns = ["service_name", "mean_req", "std_req"]
    hour_df = hour_df.merge(svc_stats, on="service_name", how="left")
    hour_df["z_score_req"] = ((hour_df["request_count"] - hour_df["mean_req"]) / hour_df["std_req"].replace(0, np.nan)).fillna(0).round(2)

    def classify_alert(r):
        if r["z_score_req"] >= 2.0 and r["error_rate_pct"] >= 12.0:
            return "TRAFFIC_SPIKE_AND_ERRORS"
        if r["z_score_req"] >= 2.0:
            return "TRAFFIC_BURST_ANOMALY"
        if r["error_rate_pct"] >= 12.0:
            return "ERROR_RATE_SURGE"
        if r["avg_latency_ms"] >= 500.0:
            return "LATENCY_DEGRADATION"
        return "NORMAL"

    hour_df["alert_reason"] = hour_df.apply(classify_alert, axis=1)
    hour_df = hour_df.drop(columns=["mean_req", "std_req"]).sort_values(["log_hour", "service_name"])

    user_df = pd.DataFrame(user_rows).sort_values("total_requests", ascending=False)
    endpoint_df = pd.DataFrame(endpoint_rows).sort_values("p95_latency_ms", ascending=False)
    ip_df = pd.DataFrame(ip_rows).sort_values(["is_burst", "request_count"], ascending=False)
    return hour_df, user_df, endpoint_df, ip_df


def run_hive_equivalent_failures(log_path):
    records = []
    with open(log_path, "r") as f:
        for line in f:
            parts = line.strip().split()
            if len(parts) < 11:
                continue
            try:
                status = int(parts[6])
                latency = int(parts[7])
            except ValueError:
                continue
            if status >= 400:
                records.append((parts[3], parts[5], status, parts[9], latency))

    conn = sqlite3.connect(":memory:")
    df_raw = pd.DataFrame(records, columns=["service_name", "endpoint", "status_code", "region", "latency_ms"])
    df_raw.to_sql("failed_logs", conn, index=False)
    query = """
    SELECT
        service_name,
        endpoint,
        status_code,
        region,
        COUNT(*) AS failure_count,
        ROUND(AVG(latency_ms), 2) AS avg_latency_ms
    FROM failed_logs
    GROUP BY service_name, endpoint, status_code, region
    ORDER BY failure_count DESC
    """
    failed_df = pd.read_sql_query(query, conn)
    conn.close()
    return failed_df


def build_charts(hour_df, user_df, endpoint_df, failed_df):
    os.makedirs(CHARTS_DIR, exist_ok=True)
    sns.set_theme(style="whitegrid", context="notebook")

    # 1. Hourly traffic volume by service with anomaly markers
    fig, ax = plt.subplots(figsize=(11, 5))
    hour_df["hour_num"] = hour_df["log_hour"].str.slice(11, 13).astype(int)
    for svc, grp in hour_df.groupby("service_name"):
        grp_s = grp.sort_values("hour_num")
        ax.plot(grp_s["hour_num"], grp_s["request_count"], marker="o", linewidth=2, label=svc)
    anoms = hour_df[hour_df["alert_reason"] != "NORMAL"]
    if not anoms.empty:
        ax.scatter(anoms["hour_num"], anoms["request_count"], color="red", s=110, zorder=5, label="Detected Anomaly")
    ax.set_title("Hourly Cloud Request Volume and Detected Anomaly Windows", fontsize=13, pad=10)
    ax.set_xlabel("Hour of Day (UTC)")
    ax.set_ylabel("Request Count")
    ax.set_xticks(range(0, 24))
    ax.legend(bbox_to_anchor=(1.02, 1), loc="upper left")
    plt.tight_layout()
    fig.savefig(os.path.join(CHARTS_DIR, "01_hourly_traffic_and_anomalies.png"), dpi=160)
    plt.close(fig)

    # 2. Failed requests (4xx vs 5xx) by service & top error status codes
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8))
    svc_err = hour_df.groupby("service_name")[["err_4xx", "err_5xx"]].sum().reset_index()
    svc_err.plot(x="service_name", y=["err_4xx", "err_5xx"], kind="bar", stacked=True,
                 color=["#f0ad4e", "#d9534f"], ax=axes[0])
    axes[0].set_title("Failed Requests (4xx vs 5xx) by Service")
    axes[0].set_xlabel("Service")
    axes[0].set_ylabel("Failed Requests")
    axes[0].tick_params(axis="x", rotation=20)
    axes[0].legend(["4xx Client Errors", "5xx Server Errors"])

    status_tot = failed_df.groupby("status_code")["failure_count"].sum().sort_values(ascending=False)
    axes[1].bar(status_tot.index.astype(str), status_tot.values, color="#4c8bf5", width=0.55)
    axes[1].set_title("Distribution of HTTP Error Status Codes")
    axes[1].set_xlabel("HTTP Status Code")
    axes[1].set_ylabel("Total Occurrences")
    plt.tight_layout()
    fig.savefig(os.path.join(CHARTS_DIR, "02_error_rate_and_failed_requests.png"), dpi=160)
    plt.close(fig)

    # 3. Latency bottlenecks (Avg vs P95 vs P99) across service + endpoint
    ep_agg = endpoint_df.groupby(["service_name", "endpoint"])[["avg_latency_ms", "p95_latency_ms", "p99_latency_ms"]].mean().reset_index()
    ep_agg["label"] = ep_agg["service_name"] + "\n" + ep_agg["endpoint"]
    ep_agg = ep_agg.sort_values("p95_latency_ms", ascending=False).head(8).iloc[::-1]
    fig, ax = plt.subplots(figsize=(10, 5.4))
    y_pos = np.arange(len(ep_agg))
    h = 0.27
    ax.barh(y_pos - h, ep_agg["avg_latency_ms"], height=h, label="Avg Latency (ms)", color="#6baed6")
    ax.barh(y_pos, ep_agg["p95_latency_ms"], height=h, label="P95 Latency (ms)", color="#fd8d3c")
    ax.barh(y_pos + h, ep_agg["p99_latency_ms"], height=h, label="P99 Latency (ms)", color="#d95f5f")
    ax.set_yticks(y_pos)
    ax.set_yticklabels(ep_agg["label"], fontsize=8.5)
    ax.set_xlabel("Latency (ms)")
    ax.set_title("Top Endpoint Performance Bottlenecks (Avg, P95, P99 Latency)", fontsize=12.5, pad=10)
    ax.legend()
    plt.tight_layout()
    fig.savefig(os.path.join(CHARTS_DIR, "03_latency_bottlenecks_p95.png"), dpi=160)
    plt.close(fig)

    # 4. User behavior segmentation
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
    seg_counts = user_df["behavior_segment"].value_counts()
    seg_colors = {"standard_user": "#4c8bf5", "power_user": "#45b376", "suspicious_high_risk": "#d95f5f"}
    axes[0].bar(seg_counts.index, seg_counts.values, color=[seg_colors.get(s, "#888") for s in seg_counts.index], width=0.5)
    axes[0].set_title("User Behavior Segments")
    axes[0].set_ylabel("Number of Users")
    axes[0].tick_params(axis="x", rotation=12)

    for seg, grp in user_df.groupby("behavior_segment"):
        axes[1].scatter(grp["total_requests"], grp["error_rate_pct"], label=seg,
                        color=seg_colors.get(seg, "#888"), alpha=0.75, s=36)
    axes[1].set_title("User Request Volume vs Error Rate (%)")
    axes[1].set_xlabel("Total Requests per User")
    axes[1].set_ylabel("Error Rate (%)")
    axes[1].legend()
    plt.tight_layout()
    fig.savefig(os.path.join(CHARTS_DIR, "04_user_behavior_segments.png"), dpi=160)
    plt.close(fig)

    # 5. Regional P95 latency heatmap across services
    piv = endpoint_df.pivot_table(index="service_name", columns="region", values="p95_latency_ms", aggfunc="mean")
    fig, ax = plt.subplots(figsize=(7.6, 4.8))
    sns.heatmap(piv, annot=True, fmt=".1f", cmap="YlOrRd", cbar_kws={"label": "Mean P95 Latency (ms)"}, ax=ax)
    ax.set_title("Regional Performance Bottleneck Heatmap (P95 Latency ms)", fontsize=12.5, pad=10)
    ax.set_xlabel("Cloud Region")
    ax.set_ylabel("Microservice")
    plt.tight_layout()
    fig.savefig(os.path.join(CHARTS_DIR, "05_regional_service_heatmap.png"), dpi=160)
    plt.close(fig)


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    mr_tsv = os.path.join(OUTPUT_DIR, "mr_combined_output.tsv")

    print("Running Hadoop Streaming MapReduce pipeline locally...")
    run_streaming_mapreduce(LOG_PATH, mr_tsv)

    hour_df, user_df, endpoint_df, ip_df = parse_mr_outputs(mr_tsv)
    failed_df = run_hive_equivalent_failures(LOG_PATH)

    hour_df.to_csv(os.path.join(OUTPUT_DIR, "hourly_traffic_anomalies.csv"), index=False)
    user_df.to_csv(os.path.join(OUTPUT_DIR, "user_behavior_profiles.csv"), index=False)
    endpoint_df.to_csv(os.path.join(OUTPUT_DIR, "endpoint_performance.csv"), index=False)
    ip_df.to_csv(os.path.join(OUTPUT_DIR, "ip_burst_alerts.csv"), index=False)
    failed_df.to_csv(os.path.join(OUTPUT_DIR, "failed_requests_breakdown.csv"), index=False)

    build_charts(hour_df, user_df, endpoint_df, failed_df)

    print("\nDetected hourly anomalies:")
    anomalies = hour_df[hour_df["alert_reason"] != "NORMAL"]
    print(anomalies[["log_hour", "service_name", "request_count", "error_rate_pct", "avg_latency_ms", "z_score_req", "alert_reason"]].to_string(index=False))

    print("\nUser segment counts:")
    print(user_df["behavior_segment"].value_counts().to_string())

    print("\nTop 5 latency bottlenecks (by P95 ms):")
    print(endpoint_df.head(5)[["service_name", "endpoint", "region", "total_calls", "avg_latency_ms", "p95_latency_ms", "p99_latency_ms"]].to_string(index=False))

    print("\nTop 5 burst/suspicious IPs:")
    print(ip_df[ip_df["is_burst"] == 1].head(5).to_string(index=False))


if __name__ == "__main__":
    main()
