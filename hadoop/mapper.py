#!/usr/bin/env python3
import sys


def parse_line(line):
    parts = line.strip().split()
    if len(parts) < 11:
        return None
    ts, ip, user_id, service, method, endpoint = parts[0:6]
    try:
        status = int(parts[6])
        latency_ms = int(parts[7])
        bytes_sent = int(parts[8])
    except ValueError:
        return None
    region = parts[9]
    hour_bucket = ts[:13] + ":00"
    return hour_bucket, ip, user_id, service, method, endpoint, status, latency_ms, bytes_sent, region


def main():
    for raw in sys.stdin:
        if not raw.strip():
            continue
        parsed = parse_line(raw)
        if parsed is None:
            sys.stderr.write("reporter:counter:CloudLogMapper,MalformedRows,1\n")
            continue

        hour_bucket, ip, user_id, service, method, endpoint, status, latency_ms, bytes_sent, region = parsed
        is_4xx = 1 if 400 <= status < 500 else 0
        is_5xx = 1 if status >= 500 else 0
        is_err = 1 if status >= 400 else 0

        # Emit four tagged records so a single MapReduce job produces all summary tables
        print(f"HOUR|{hour_bucket}|{service}\t1\t{is_4xx}\t{is_5xx}\t{latency_ms}\t{bytes_sent}")
        print(f"USER|{user_id}\t1\t{is_err}\t{latency_ms}\t{bytes_sent}\t{service}")
        print(f"ENDPOINT|{service}|{endpoint}|{region}\t1\t{is_4xx}\t{is_5xx}\t{latency_ms}")
        print(f"IP|{ip}|{hour_bucket}\t1\t{is_err}\t{status}")


if __name__ == "__main__":
    main()
