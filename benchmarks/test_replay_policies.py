from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from benchmarks.replay_policies import SCENARIOS, main


class ReplayPoliciesTest(unittest.TestCase):
    def test_small_run_covers_every_scenario(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "results.json"
            printed = io.StringIO()
            with redirect_stdout(printed):
                main(["--requests", "70", "--seeds", "1", "--output", str(path)])
            report = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(report["mode"], "simulated")
        self.assertEqual(list(report["results"]), list(SCENARIOS))
        for name, rows in report["results"].items():
            self.assertEqual([row["policy"] for row in rows][:3], ["single", "ready_lists", "dynamic"])
            self.assertIn(f"| {name} |", printed.getvalue())


if __name__ == "__main__":
    unittest.main()
