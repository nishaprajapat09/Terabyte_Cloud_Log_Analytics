import os
import subprocess
import tempfile
import unittest

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MAPPER = os.path.join(BASE_DIR, "hadoop", "mapper.py")
REDUCER = os.path.join(BASE_DIR, "hadoop", "reducer.py")

import sys
sys.path.insert(0, os.path.join(BASE_DIR, "hadoop"))
import mapper
import reducer


class TestCloudLogPipeline(unittest.TestCase):
    def test_parse_valid_line(self):
        line = "2026-12-16T14:23:11Z 10.24.18.52 usr_1042 auth-service POST /api/v1/login 200 42 512 us-east-1 Chrome/120"
        parsed = mapper.parse_line(line)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed[0], "2026-12-16T14:00")
        self.assertEqual(parsed[3], "auth-service")
        self.assertEqual(parsed[6], 200)
        self.assertEqual(parsed[7], 42)

    def test_parse_malformed_line(self):
        self.assertIsNone(mapper.parse_line("BAD_ROW_ONLY_ONE_TOKEN"))
        self.assertIsNone(mapper.parse_line("2026-12-16T14:23:11Z 10.0.0.1 usr_1 svc GET / 200x 42 512 us-east-1 Chrome"))

    def test_percentile_math(self):
        vals = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
        self.assertAlmostEqual(reducer.percentile(vals, 50), 55.0)
        self.assertAlmostEqual(reducer.percentile(vals, 95), 95.5)

    def test_end_to_end_mapreduce_pipe(self):
        sample_logs = "\n".join([
            "2026-12-16T10:01:00Z 10.0.0.5 usr_1001 search-api GET /api/v1/search 200 50 1200 us-east-1 Chrome/120",
            "2026-12-16T10:02:00Z 10.0.0.5 usr_1001 search-api GET /api/v1/search 503 450 300 us-east-1 Chrome/120",
            "MALFORMED_LINE",
        ]) + "\n"

        with tempfile.NamedTemporaryFile("w", delete=False, suffix=".log") as tmp:
            tmp.write(sample_logs)
            tmp_path = tmp.name

        try:
            cmd = f'LC_ALL=C python3 "{MAPPER}" < "{tmp_path}" | LC_ALL=C sort | python3 "{REDUCER}"'
            res = subprocess.run(cmd, shell=True, capture_output=True, text=True, check=True)
            lines = res.stdout.strip().splitlines()
            hour_rows = [l.split("\t") for l in lines if l.startswith("HOUR\t")]
            user_rows = [l.split("\t") for l in lines if l.startswith("USER\t")]
            ep_rows = [l.split("\t") for l in lines if l.startswith("ENDPOINT\t")]

            self.assertEqual(len(hour_rows), 1)
            self.assertEqual(hour_rows[0][3], "2")      # request_count
            self.assertEqual(hour_rows[0][5], "1")      # err_5xx
            self.assertEqual(hour_rows[0][6], "50.0")   # error_rate_pct
            self.assertEqual(len(user_rows), 1)
            self.assertEqual(user_rows[0][8], "suspicious_high_risk")
            self.assertEqual(len(ep_rows), 1)
            self.assertIn("MalformedRows", res.stderr)
        finally:
            os.remove(tmp_path)


if __name__ == "__main__":
    unittest.main()
