#!/usr/bin/env python3
import sys
import math


def percentile(sorted_vals, pct):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return float(sorted_vals[int(k)])
    return float(sorted_vals[f] * (c - k) + sorted_vals[c] * (k - f))


def flush_group(key, rows):
    parts = key.split("|")
    rec_type = parts[0]

    if rec_type == "HOUR":
        _, hour_bucket, service = parts
        req_count = 0
        err_4xx = 0
        err_5xx = 0
        lat_sum = 0
        bytes_sum = 0
        max_lat = 0
        for vals in rows:
            c, e4, e5, lat, b = int(vals[0]), int(vals[1]), int(vals[2]), int(vals[3]), int(vals[4])
            req_count += c
            err_4xx += e4
            err_5xx += e5
            lat_sum += lat
            bytes_sum += b
            if lat > max_lat:
                max_lat = lat
        avg_lat = round(lat_sum / req_count, 2) if req_count else 0.0
        err_rate = round((err_4xx + err_5xx) / req_count * 100.0, 2) if req_count else 0.0
        print(f"HOUR\t{hour_bucket}\t{service}\t{req_count}\t{err_4xx}\t{err_5xx}\t{err_rate}\t{avg_lat}\t{max_lat}\t{bytes_sum}")

    elif rec_type == "USER":
        _, user_id = parts
        req_count = 0
        err_count = 0
        lat_sum = 0
        bytes_sum = 0
        services = set()
        for vals in rows:
            req_count += int(vals[0])
            err_count += int(vals[1])
            lat_sum += int(vals[2])
            bytes_sum += int(vals[3])
            services.add(vals[4])
        err_rate = round(err_count / req_count * 100.0, 2) if req_count else 0.0
        avg_lat = round(lat_sum / req_count, 2) if req_count else 0.0
        if req_count >= 500 or err_rate >= 25.0:
            segment = "suspicious_high_risk"
        elif req_count >= 150:
            segment = "power_user"
        else:
            segment = "standard_user"
        print(f"USER\t{user_id}\t{req_count}\t{err_count}\t{err_rate}\t{avg_lat}\t{bytes_sum}\t{len(services)}\t{segment}")

    elif rec_type == "ENDPOINT":
        _, service, endpoint, region = parts
        req_count = 0
        err_4xx = 0
        err_5xx = 0
        latencies = []
        for vals in rows:
            req_count += int(vals[0])
            err_4xx += int(vals[1])
            err_5xx += int(vals[2])
            latencies.append(int(vals[3]))
        latencies.sort()
        avg_lat = round(sum(latencies) / req_count, 2) if req_count else 0.0
        p95 = round(percentile(latencies, 95), 2)
        p99 = round(percentile(latencies, 99), 2)
        err_rate = round((err_4xx + err_5xx) / req_count * 100.0, 2) if req_count else 0.0
        print(f"ENDPOINT\t{service}\t{endpoint}\t{region}\t{req_count}\t{err_4xx}\t{err_5xx}\t{err_rate}\t{avg_lat}\t{p95}\t{p99}")

    elif rec_type == "IP":
        _, ip, hour_bucket = parts
        req_count = 0
        err_count = 0
        auth_fail = 0
        for vals in rows:
            req_count += int(vals[0])
            err_count += int(vals[1])
            if int(vals[2]) in (401, 403, 429):
                auth_fail += 1
        err_rate = round(err_count / req_count * 100.0, 2) if req_count else 0.0
        is_burst = 1 if (req_count >= 150 or auth_fail >= 25) else 0
        print(f"IP\t{ip}\t{hour_bucket}\t{req_count}\t{err_count}\t{auth_fail}\t{err_rate}\t{is_burst}")


def main():
    current_key = None
    buffer = []

    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line:
            continue
        fields = line.split("\t")
        key = fields[0]
        vals = fields[1:]

        if key == current_key:
            buffer.append(vals)
        else:
            if current_key is not None:
                flush_group(current_key, buffer)
            current_key = key
            buffer = [vals]

    if current_key is not None:
        flush_group(current_key, buffer)


if __name__ == "__main__":
    main()
