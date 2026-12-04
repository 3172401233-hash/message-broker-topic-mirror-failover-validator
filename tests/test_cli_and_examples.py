# -*- coding: utf-8 -*-
"""End-to-end checks: example files, CLI entry point and subprocess run."""

import contextlib
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from mirror_validator import validate_dict
from mirror_validator.__main__ import main

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES_DIR = ROOT / "examples"

EXPECTED_STATUS = {
    "healthy_mirror.json": "healthy",
    "leader_switch_stale_mapping.json": "recovery_required",
    "partial_replication.json": "degraded",
    "duplicate_checkpoint.json": "degraded",
}


class ExampleScenarioTests(unittest.TestCase):
    def test_all_example_files_exist_and_match_expected_status(self):
        for filename, expected_status in EXPECTED_STATUS.items():
            with self.subTest(filename=filename):
                path = EXAMPLES_DIR / filename
                self.assertTrue(path.exists(), "missing example %s" % path)
                data = json.loads(path.read_text(encoding="utf-8"))
                report = validate_dict(data)
                self.assertEqual(report["status"], expected_status)
                self.assertTrue(report["simulated"])

    def test_example_leader_report_contains_required_outputs(self):
        data = json.loads(
            (EXAMPLES_DIR / "leader_switch_stale_mapping.json").read_text(
                encoding="utf-8"))
        report = validate_dict(data)
        self.assertEqual(report["recovery_point"]["source_offset"], 8)
        self.assertEqual(len(report["duplicate_consumption"]), 3)
        self.assertEqual(
            [item["source_offset"] for item in report["skipped_records"]],
            [10, 11],
        )
        self.assertTrue(report["recovery_order"])


class CliTests(unittest.TestCase):
    def test_cli_json_flag_prints_parseable_report(self):
        scenario = EXAMPLES_DIR / "leader_switch_stale_mapping.json"
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            return_code = main(["--json", str(scenario)])
        self.assertEqual(return_code, 0)
        report = json.loads(buffer.getvalue())
        self.assertEqual(report["status"], "recovery_required")
        self.assertEqual(report["tool"], "mirror_validator")

    def test_cli_text_default_demo_mentions_simulation(self):
        buffer = io.StringIO()
        with contextlib.redirect_stdout(buffer):
            return_code = main([])
        text = buffer.getvalue()
        self.assertEqual(return_code, 0)
        self.assertIn("模拟", text)
        self.assertIn("镜像可见范围", text)
        self.assertIn("恢复点", text)
        self.assertIn("恢复顺序", text)
        self.assertIn("重复消费", text)
        self.assertIn("跳过记录", text)

    def test_cli_out_writes_json_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            out_path = Path(temp_dir) / "report.json"
            buffer = io.StringIO()
            with contextlib.redirect_stdout(buffer):
                return_code = main([
                    str(EXAMPLES_DIR / "healthy_mirror.json"),
                    "--json",
                    "--out", str(out_path),
                ])
            self.assertEqual(return_code, 0)
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["status"], "healthy")
            printed = json.loads(buffer.getvalue())
            self.assertEqual(printed["status"], "healthy")

    def test_module_invocation_in_subprocess(self):
        scenario = EXAMPLES_DIR / "partial_replication.json"
        process = subprocess.run(
            [sys.executable, "-m", "mirror_validator", str(scenario)],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        self.assertIn("模拟", process.stdout)
        self.assertIn("degraded", process.stdout)

    def test_module_json_invocation_in_subprocess(self):
        scenario = EXAMPLES_DIR / "duplicate_checkpoint.json"
        process = subprocess.run(
            [sys.executable, "-m", "mirror_validator", str(scenario), "--json"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
        )
        self.assertEqual(process.returncode, 0, process.stderr)
        report = json.loads(process.stdout)
        self.assertEqual(report["status"], "degraded")
        self.assertEqual(report["checkpoints"]["duplicate_groups"][0]["occurrences"], 3)


if __name__ == "__main__":
    unittest.main()
