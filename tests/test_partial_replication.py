# -*- coding: utf-8 -*-
"""Required coverage: partial replication and mirror interruption."""

import copy
import unittest

from mirror_validator import validate_dict
from mirror_validator.scenarios import partial_replication_scenario


class PartialReplicationTests(unittest.TestCase):
    def setUp(self):
        self.data = partial_replication_scenario()
        self.report = validate_dict(self.data)

    def test_interruption_is_reported_but_prefix_is_clean(self):
        report = self.report
        self.assertEqual(report["status"], "degraded")
        finding_codes = [f["code"] for f in report["findings"]]
        self.assertIn("mirror_interrupted", finding_codes)
        self.assertEqual(report["summary"]["severity_counts"]["error"], 0)
        self.assertEqual(report["summary"]["severity_counts"]["warning"], 1)

        interruption = report["replication"]
        self.assertEqual(interruption["state"], "interrupted")
        self.assertEqual(interruption["at_source_offset"], 7)
        self.assertTrue(interruption["partial_batch"])
        self.assertTrue(interruption["resumable"])

    def test_visible_range_only_counts_appended_records(self):
        visible = self.report["visible_range"]
        self.assertEqual(visible["target_physical"]["start"], 0)
        self.assertEqual(visible["target_physical"]["end"], 7)
        self.assertEqual(visible["target_physical"]["count"], 7)
        clean = visible["clean_prefix"]
        self.assertEqual((clean["target_end"], clean["source_end"]), (7, 7))
        self.assertIsNone(clean["stop_code"])
        self.assertEqual(visible["valid_target_offsets"], list(range(7)))

        coverage = {row["source_offset"]: row for row in report_mapping(self.report)}
        self.assertEqual(coverage[6]["status"], "mirrored")
        self.assertEqual(coverage[6]["target_offsets"], [6])

    def test_recovery_point_resumes_after_last_applied_record(self):
        recovery = self.report["recovery_point"]
        self.assertEqual(
            (recovery["source_offset"], recovery["target_offset"],
             recovery["source_epoch"]),
            (7, 7, 2),
        )
        self.assertEqual(recovery["basis"], "consistent_checkpoint")
        self.assertEqual(recovery["safe_checkpoint"]["id"], "cp-partial-1")

    def test_tail_is_pending_not_skipped(self):
        self.assertEqual(self.report["skipped_records"], [])
        pending = [item["source_offset"] for item in self.report["pending_records"]]
        self.assertEqual(pending, [7, 8, 9])
        self.assertTrue(all(item["reason"] == "interrupted_before_fetch"
                            for item in self.report["pending_records"]))
        self.assertEqual(
            self.report["visible_range"]["replication_lag_source_offsets"], 3)

    def test_recovery_order_resumes_without_unneeded_truncation(self):
        steps = {step["code"]: step for step in self.report["recovery_order"]}
        resume = steps["resume_replication"]
        self.assertTrue(resume["required"])
        self.assertEqual(resume["offsets"]["source_offset"], 7)
        self.assertEqual(resume["offsets"]["target_offset"], 7)
        self.assertEqual(resume["offsets"]["source_epoch"], 2)

        truncate = steps["truncate_target_suffix"]
        self.assertFalse(truncate["required"])
        self.assertEqual(truncate["offsets"]["truncate_target_offset"], 7)

        verify = steps["verify_and_resume_consumers"]
        self.assertTrue(verify["required"])

    def test_checkpoint_ahead_of_target_creates_skip_faults(self):
        data = copy.deepcopy(self.data)
        data["checkpoints"] = [{
            "id": "cp-ahead-of-data",
            "source_offset": 9,
            "target_offset": 9,
            "source_epoch": 2,
            "committed_at": "2026-12-05T02:10:00+08:00",
        }]
        report = validate_dict(data)

        self.assertEqual(report["status"], "recovery_required")
        codes = [f["code"] for f in report["findings"]]
        self.assertIn("checkpoint_target_beyond_log", codes)
        self.assertIn("record_skipped", codes)

        skipped = [item["source_offset"] for item in report["skipped_records"]]
        self.assertEqual(skipped, [7, 8])
        pending = [item["source_offset"] for item in report["pending_records"]]
        self.assertEqual(pending, [9])

        recovery = report["recovery_point"]
        self.assertEqual((recovery["source_offset"], recovery["target_offset"]),
                         (7, 7))
        self.assertIsNone(recovery["safe_checkpoint"])

        truncate = next(step for step in report["recovery_order"]
                        if step["code"] == "truncate_target_suffix")
        self.assertFalse(truncate["required"])


def report_mapping(report):
    return report["mapping"]["source_coverage"]


if __name__ == "__main__":
    unittest.main()
