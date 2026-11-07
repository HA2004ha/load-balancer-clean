"""Parser-only benchmark tests: no services or external commands are started."""

import importlib.util
import io
from pathlib import Path
from types import SimpleNamespace
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch


spec = importlib.util.spec_from_file_location(
    "benchmark_under_test", Path(__file__).with_name("benchmark.py"))
benchmark = importlib.util.module_from_spec(spec)
spec.loader.exec_module(benchmark)

WRK_OUTPUT = """Running 5s test @ https://127.0.0.1:8443/api/echo
  8 threads and 100 connections
  Thread Stats   Avg      Stdev     Max   +/- Stdev
    Latency     2.34ms    1.00ms   50.00ms   90.00%
    Req/Sec     2.42k     1.00k    3.00k     90.00%
  Latency Distribution
     50%    2.00ms
     75%    3.00ms
     90%    4.00ms
     99%   12.34ms
  12345 requests in 5.10s, 1.23MB read
Requests/sec:   2420.59
Transfer/sec:    247.00KB
"""


class WrkParserTests(unittest.TestCase):
    def parse(self, output):
        with patch.object(benchmark, "sh", return_value=SimpleNamespace(stdout=output)) as run:
            with redirect_stdout(io.StringIO()) as printed:
                result = benchmark.wrk("/api/echo", 100, "5s")
        run.assert_called_once_with([
            "wrk", "-t8", "-c100", "-d5s", "--latency",
            f"https://127.0.0.1:{benchmark.PORT}/api/echo",
        ])
        self.assertIn(output, printed.getvalue())
        return result

    def test_parses_totals_and_actual_duration(self):
        self.assertEqual(self.parse(WRK_OUTPUT), {
            "rps": 2420.59, "avg_latency": "2.34ms", "p99": "12.34ms",
            "requests": 12345, "elapsed_seconds": 5.1, "errors": "0",
        })

    def test_preserves_both_socket_and_non_success_errors(self):
        output = WRK_OUTPUT + (
            "  Socket errors: connect 1, read 2, write 3, timeout 4\n"
            "  Non-2xx or 3xx responses: 567\n")
        self.assertEqual(self.parse(output)["errors"], "sock=10; non2xx=567")

    def test_individual_error_categories(self):
        for line, expected in (
            ("  Socket errors: connect 0, read 2, write 0, timeout 3\n", "sock=5"),
            ("  Non-2xx or 3xx responses: 42\n", "non2xx=42"),
        ):
            with self.subTest(expected=expected):
                self.assertEqual(self.parse(WRK_OUTPUT + line)["errors"], expected)

    def test_elapsed_time_units(self):
        for value, seconds in (("5100ms", 5.1), ("5100000us", 5.1),
                               ("1.50m", 90), ("1h", 3600)):
            with self.subTest(value=value):
                result = self.parse(WRK_OUTPUT.replace("5.10s", value))
                self.assertAlmostEqual(result["elapsed_seconds"], seconds)

    def test_missing_required_fields_fail_clearly(self):
        for prefix, fields in (
            ("Requests/sec:", "rps"), ("    Latency ", "avg_latency"),
            ("     99%", "p99"), ("  12345 requests", "requests, elapsed_seconds"),
        ):
            with self.subTest(fields=fields):
                output = "\n".join(line for line in WRK_OUTPUT.splitlines()
                                   if not line.startswith(prefix))
                with self.assertRaisesRegex(ValueError, f"Cannot parse wrk output: missing {fields}"):
                    self.parse(output)

    def test_empty_output_fails_clearly(self):
        with self.assertRaisesRegex(ValueError, "Cannot parse wrk output: missing"):
            self.parse("")

    def test_malformed_required_values_fail_clearly(self):
        for old, new, field in (("2420.59", "n/a", "rps"),
                                ("2.34ms", "n/a", "avg_latency"),
                                ("12.34ms", "n/a", "p99"),
                                ("5.10s", "unknown", "elapsed_seconds")):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, f"Cannot parse wrk output: missing .*{field}"):
                    self.parse(WRK_OUTPUT.replace(old, new))

    def test_zero_elapsed_time_fails_clearly(self):
        with self.assertRaisesRegex(ValueError, "elapsed_seconds must be positive"):
            self.parse(WRK_OUTPUT.replace("5.10s", "0.00s"))


if __name__ == "__main__":
    unittest.main()
