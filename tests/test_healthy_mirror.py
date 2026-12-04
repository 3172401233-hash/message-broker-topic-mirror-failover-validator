# -*- coding: utf-8 -*-
"""Baseline: a healthy, fully caught-up simulated mirror."""

import json
import unittest

from mirror_validator import validate_dict, validate_scenario
from mirror_validator.scenarios import healthy_scenario
from mirror_validator.model import Scenario


class HealthyMirrorTests(unittest.TestCase):
    def test_healthy_mirror_reports_no_faults(self):
        report = validate_dict(healthy_scenario())

        self.assertEqual(report["simulated"], True)
        self.assertEqual(report["status"], "healthy")
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["offset_misalignments"], [])
        self.assertEqual(report["duplicate_consumption"], [])
        self.assertEqual(report["skipped_records"], [])
        self.assertEqual(report["pending_records"], [])
        self.assertEqual(report["summary"]["severity_counts"],
                         {"critical": 0, "error": 0, "warning": 0, "info": 0})

    def test_visible_range_and_recovery_point(self):
        report = validate_dict(healthy_scenario())
        clean = report["visible_range"]["clean_prefix"]
        self.assertEqual(
            (clean["target_start"], clean["target_end"],
             clean["source_start"], clean["source_end"]),
            (0, 10, 0, 10),
        )
        self.assertEqual(clean["target_offsets"], list(range(10)))
        self.assertEqual(clean["source_offsets"], list(range(10)))

        recovery = report["recovery_point"]
        self.assertEqual(
            (recovery["source_offset"], recovery["target_offset"],
             recovery["source_epoch"]),
            (10, 10, 0),
        )
        self.assertEqual(recovery["basis"], "consistent_checkpoint")
        self.assertEqual(recovery["safe_checkpoint"]["id"], "cp-healthy-1")

    def test_validate_scenario_accepts_normalized_model(self):
        scenario = Scenario.from_dict(healthy_scenario())
        report = validate_scenario(scenario)
        self.assertEqual(report["status"], "healthy")

    def test_json_roundtrip_keeps_report_serializable(self):
        data = json.loads(json.dumps(healthy_scenario(), ensure_ascii=False))
        report = validate_dict(data)
        encoded = json.dumps(report, ensure_ascii=False)
        self.assertIn("healthy", encoded)
        reparsed = json.loads(encoded)
        self.assertEqual(reparsed["recovery_point"]["source_offset"], 10)

    def test_recovery_order_short_path_for_healthy(self):
        report = validate_dict(healthy_scenario())
        codes = [step["code"] for step in report["recovery_order"]]
        self.assertIn("resume_replication", codes)
        self.assertIn("verify_and_resume_consumers", codes)
        resume = next(step for step in report["recovery_order"]
                      if step["code"] == "resume_replication")
        self.assertEqual(resume["offsets"]["source_offset"], 10)
        self.assertTrue(resume["required"])


if __name__ == "__main__":
    unittest.main()
