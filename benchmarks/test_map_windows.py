from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class WindowCommandTests(unittest.TestCase):
    def run_windows(self, output, *windows):
        root = Path(__file__).resolve().parents[1]
        return subprocess.run(
            [
                sys.executable,
                str(root / "benchmarks/map_windows.py"),
                "--repo",
                str(root),
                "--output",
                str(output),
                "--label",
                "smoke",
                "--requests",
                "5",
                "--repetitions",
                "2",
                "--windows",
                *windows,
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_nested_report_has_one_sample_per_window_per_round(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "reports" / "map.json"
            result = self.run_windows(output, "1", "3")
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(output.read_text())
        self.assertEqual(set(report["median_seconds"]), {"1", "3"})
        self.assertCountEqual(
            [(trial["repetition"], trial["window"]) for trial in report["trials"]],
            [(0, 1), (0, 3), (1, 1), (1, 3)],
        )

    def test_repeated_window_does_not_overweight_one_case(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "map.json"
            result = self.run_windows(output, "3", "3")
            self.assertEqual(result.returncode, 2)
            self.assertIn("distinct", result.stderr)
            self.assertFalse(output.exists())
