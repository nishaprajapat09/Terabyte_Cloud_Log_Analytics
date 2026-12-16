import os
import pandas as pd
import plotly.express as px
import streamlit as st

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "output")

st.set_page_config(page_title="Terabyte-Scale Cloud Log Analytics", layout="wide")


@st.cache_data
def load_outputs():
    hourly = pd.read_csv(os.path.join(OUTPUT_DIR, "hourly_traffic_anomalies.csv"))
    users = pd.read_csv(os.path.join(OUTPUT_DIR, "user_behavior_profiles.csv"))
    endpoints = pd.read_csv(os.path.join(OUTPUT_DIR, "endpoint_performance.csv"))
    ip_alerts = pd.read_csv(os.path.join(OUTPUT_DIR, "ip_burst_alerts.csv"))
    failed = pd.read_csv(os.path.join(OUTPUT_DIR, "failed_requests_breakdown.csv"))
    return hourly, users, endpoints, ip_alerts, failed


hourly_df, user_df, endpoint_df, ip_df, failed_df = load_outputs()

st.title("Terabyte-Scale Cloud Log Analytics Platform")
st.caption("Hadoop MapReduce Streaming & Apache Hive Data Warehouse Analytics Dashboard")

total_req = int(hourly_df["request_count"].sum())
total_err = int(hourly_df["err_4xx"].sum() + hourly_df["err_5xx"].sum())
err_pct = (total_err / total_req * 100) if total_req else 0.0
anom_count = int((hourly_df["alert_reason"] != "NORMAL").sum())
risk_users = int((user_df["behavior_segment"] == "suspicious_high_risk").sum())

k1, k2, k3, k4, k5 = st.columns(5)
k1.metric("Total Log Events", f"{total_req:,}")
k2.metric("Failed Requests", f"{total_err:,}")
k3.metric("Overall Error Rate", f"{err_pct:.2f}%")
k4.metric("Anomaly Windows", f"{anom_count}")
k5.metric("High-Risk Users", f"{risk_users}")

tab_anom, tab_fail, tab_perf, tab_users = st.tabs([
    "Anomaly Detection",
    "Failed Requests",
    "Latency Bottlenecks",
    "User Behavior Profiles",
])

with tab_anom:
    svcs = sorted(hourly_df["service_name"].unique())
    sel_svcs = st.multiselect("Filter Microservices", svcs, default=svcs)
    sub_h = hourly_df[hourly_df["service_name"].isin(sel_svcs)]

    fig_t = px.line(
        sub_h, x="log_hour", y="request_count", color="service_name", markers=True,
        title="Hourly Request Volume by Microservice",
    )
    st.plotly_chart(fig_t, use_container_width=True)

    st.subheader("Detected Anomaly Alerts")
    alerts_only = sub_h[sub_h["alert_reason"] != "NORMAL"]
    st.dataframe(alerts_only, use_container_width=True)

    st.subheader("Suspicious Burst IPs")
    st.dataframe(ip_df[ip_df["is_burst"] == 1].head(25), use_container_width=True)

with tab_fail:
    c1, c2 = st.columns(2)
    with c1:
        svc_err = hourly_df.groupby("service_name")[["err_4xx", "err_5xx"]].sum().reset_index()
        melted = svc_err.melt(id_vars="service_name", var_name="Error Type", value_name="Count")
        fig_e = px.bar(melted, x="service_name", y="Count", color="Error Type", barmode="stack",
                       title="4xx vs 5xx Errors by Service")
        st.plotly_chart(fig_e, use_container_width=True)
    with c2:
        code_tot = failed_df.groupby("status_code")["failure_count"].sum().reset_index()
        code_tot["status_code"] = code_tot["status_code"].astype(str)
        fig_c = px.bar(code_tot, x="status_code", y="failure_count", title="Errors by HTTP Status Code")
        st.plotly_chart(fig_c, use_container_width=True)

    st.subheader("Top Failing Endpoints & Regions")
    st.dataframe(failed_df.head(30), use_container_width=True)

with tab_perf:
    piv = endpoint_df.pivot_table(index="service_name", columns="region", values="p95_latency_ms", aggfunc="mean").round(1)
    fig_hm = px.imshow(piv, text_auto=True, color_continuous_scale="YlOrRd",
                       title="Mean P95 Latency (ms) by Service and Region")
    st.plotly_chart(fig_hm, use_container_width=True)

    st.subheader("Endpoint Latency Percentiles")
    st.dataframe(endpoint_df, use_container_width=True)

with tab_users:
    seg_cnt = user_df["behavior_segment"].value_counts().reset_index()
    seg_cnt.columns = ["behavior_segment", "users"]
    fig_u = px.scatter(
        user_df, x="total_requests", y="error_rate_pct", color="behavior_segment",
        size="distinct_services", hover_data=["user_id", "avg_latency_ms"],
        title="User Behavior Profiling: Volume vs Error Rate",
    )
    st.plotly_chart(fig_u, use_container_width=True)
    st.dataframe(user_df.head(50), use_container_width=True)
