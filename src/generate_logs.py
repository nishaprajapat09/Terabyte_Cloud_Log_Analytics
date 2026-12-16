#!/usr/bin/env python3
import argparse
import os
import random
from datetime import datetime, timedelta

SERVICES = {
    "auth-service": {
        "endpoints": ["/api/v1/login", "/api/v1/logout", "/api/v1/token"],
        "methods": ["POST", "POST", "GET"],
        "base_lat": (25, 95),
        "bytes": (320, 1400),
    },
    "order-service": {
        "endpoints": ["/api/v1/orders", "/api/v1/orders/create", "/api/v1/orders/status"],
        "methods": ["GET", "POST", "GET"],
        "base_lat": (45, 160),
        "bytes": (850, 4200),
    },
    "payment-gateway": {
        "endpoints": ["/api/v1/pay", "/api/v1/refund", "/api/v1/verify"],
        "methods": ["POST", "POST", "GET"],
        "base_lat": (70, 220),
        "bytes": (500, 1900),
    },
    "search-api": {
        "endpoints": ["/api/v1/search", "/api/v1/suggest", "/api/v1/catalog"],
        "methods": ["GET", "GET", "GET"],
        "base_lat": (18, 85),
        "bytes": (1200, 9500),
    },
    "storage-cdn": {
        "endpoints": ["/api/v1/files", "/api/v1/upload", "/api/v1/assets"],
        "methods": ["GET", "PUT", "GET"],
        "base_lat": (55, 190),
        "bytes": (4000, 64000),
    },
}

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "ap-south-1"]
AGENTS = ["Chrome/120", "MobileApp/4.2", "Safari/17", "PythonClient/3.11"]
NORMAL_USERS = [f"usr_{i:04d}" for i in range(1001, 1450)]
POWER_USERS = [f"usr_{i:04d}" for i in range(2001, 2035)]
RISK_USERS = [f"usr_{i:04d}" for i in range(9001, 9009)]


def generate_logs(num_rows, out_path, seed=42):
    rng = random.Random(seed)
    base_day = datetime(2026, 12, 16, 0, 0, 0)
    os.makedirs(os.path.dirname(out_path), exist_ok=True)

    svc_names = list(SERVICES.keys())
    lines = []

    for i in range(num_rows):
        # decide whether this event belongs to baseline traffic or an injected anomaly window
        roll = rng.random()

        if roll < 0.085:
            # Scenario 1: DDoS / Bot burst at 14:00 on search-api
            hour = 14
            svc = "search-api"
            ep_idx = 0
            ip = f"185.220.101.{rng.randint(1, 8)}"
            user = rng.choice(RISK_USERS) if rng.random() < 0.7 else "anon"
            agent = "BotScanner/1.0"
            region = rng.choice(["eu-west-1", "us-east-1"])
            status = rng.choices([200, 429, 403, 503], weights=[0.42, 0.38, 0.12, 0.08])[0]
            latency = rng.randint(120, 640)
        elif roll < 0.140:
            # Scenario 2: Payment gateway outage / DB pool exhaustion at 17:00
            hour = 17
            svc = "payment-gateway"
            ep_idx = 0
            ip = f"10.24.{rng.randint(10, 40)}.{rng.randint(2, 240)}"
            user = rng.choice(NORMAL_USERS + POWER_USERS)
            agent = rng.choice(AGENTS)
            region = rng.choice(REGIONS)
            status = rng.choices([200, 502, 503, 504], weights=[0.30, 0.25, 0.25, 0.20])[0]
            latency = rng.randint(850, 2600)
        elif roll < 0.175:
            # Scenario 3: Credential stuffing / auth brute force at 09:00
            hour = 9
            svc = "auth-service"
            ep_idx = 0
            ip = f"45.155.205.{rng.randint(10, 16)}"
            user = rng.choice(RISK_USERS)
            agent = "PythonClient/3.11"
            region = rng.choice(["us-east-1", "ap-south-1"])
            status = rng.choices([401, 403, 429, 200], weights=[0.52, 0.25, 0.15, 0.08])[0]
            latency = rng.randint(45, 210)
        else:
            # Baseline traffic across 24 hours with natural daytime peak
            hour = rng.choices(
                list(range(24)),
                weights=[2, 2, 1, 1, 2, 3, 4, 6, 8, 9, 10, 11, 11, 10, 10, 9, 9, 8, 8, 7, 6, 5, 4, 3],
            )[0]
            svc = rng.choice(svc_names)
            ep_idx = rng.randrange(len(SERVICES[svc]["endpoints"]))
            ip = f"10.24.{rng.randint(1, 50)}.{rng.randint(2, 245)}"
            user = rng.choice(POWER_USERS) if rng.random() < 0.22 else rng.choice(NORMAL_USERS)
            agent = rng.choice(AGENTS)
            region = rng.choice(REGIONS)
            status = rng.choices([200, 201, 400, 404, 500], weights=[0.88, 0.06, 0.025, 0.025, 0.01])[0]
            lo, hi = SERVICES[svc]["base_lat"]
            latency = rng.randint(lo, hi)
            # Scenario 4: persistent regional CDN latency bottleneck in ap-south-1
            if svc == "storage-cdn" and region == "ap-south-1" and ep_idx == 0:
                latency += rng.randint(360, 880)

        minute = rng.randint(0, 59)
        second = rng.randint(0, 59)
        ts = (base_day + timedelta(hours=hour, minutes=minute, seconds=second)).strftime("%Y-%m-%dT%H:%M:%SZ")
        endpoint = SERVICES[svc]["endpoints"][ep_idx]
        method = SERVICES[svc]["methods"][ep_idx]
        b_lo, b_hi = SERVICES[svc]["bytes"]
        bytes_sent = rng.randint(b_lo, b_hi)

        lines.append(f"{ts} {ip} {user} {svc} {method} {endpoint} {status} {latency} {bytes_sent} {region} {agent}")

    # inject a tiny number of malformed lines to verify parser resilience
    lines.append("MALFORMED_LINE_MISSING_FIELDS")
    lines.append("2026-12-16T12:00:00Z 10.0.0.1 usr_1001 auth-service POST /api/v1/login NOT_A_STATUS 40 200 us-east-1 Chrome/120")

    lines.sort()
    with open(out_path, "w") as f:
        f.write("\n".join(lines) + "\n")

    print(f"Generated {len(lines)} log lines at {out_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=60000)
    parser.add_argument("--out", type=str, default=os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "cloud_access_sample.log"))
    args = parser.parse_args()
    generate_logs(args.rows, args.out)
