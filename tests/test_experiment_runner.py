"""实验失败也必须留下可复现证据，并向调用者返回失败。"""

import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from experiments import runner


class TestExperimentEvidence(unittest.TestCase):
    def record(self, directory, fn):
        with patch.object(runner, "EVIDENCE_ROOT", Path(directory)), \
             patch.object(runner, "_environment", return_value={"seed": 42}), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return runner.run_and_record("test_exp", "python run.py --exp test_exp", fn)

    def test_success_archives_stdout_stderr_result_and_metadata(self):
        def experiment():
            print("observation: 123")
            print("diagnostic", file=sys.stderr)
            return {"passed": True, "rows": 123}
        with tempfile.TemporaryDirectory() as directory:
            self.record(directory, experiment)
            out = Path(directory) / "test_exp"
            for leaf in ("command.txt", "output.log", "result.json", "timestamp.txt", "meta.json", "meta.txt"):
                self.assertTrue((out / leaf).is_file(), leaf)
            log = (out / "output.log").read_text(encoding="utf-8")
            self.assertIn("observation: 123", log)
            self.assertIn("diagnostic", log)
            self.assertEqual(json.loads((out / "result.json").read_text(encoding="utf-8"))["rows"], 123)

    def test_failed_criterion_preserves_observations_and_raises(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(RuntimeError):
                self.record(directory, lambda: {"passed": False, "observed_rows": 9})
            result = json.loads((Path(directory) / "test_exp" / "result.json").read_text(encoding="utf-8"))
            self.assertFalse(result["passed"])
            self.assertEqual(result["observed_rows"], 9)

    def test_exception_archives_traceback_before_propagating(self):
        def broken():
            print("before failure")
            raise OSError("injected experiment failure")
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(OSError):
                self.record(directory, broken)
            out = Path(directory) / "test_exp"
            log = (out / "output.log").read_text(encoding="utf-8")
            self.assertIn("before failure", log)
            self.assertIn("Traceback", log)
            self.assertIn("injected experiment failure", log)
            self.assertFalse(json.loads((out / "meta.json").read_text(encoding="utf-8"))["passed"])


if __name__ == "__main__":
    unittest.main()
