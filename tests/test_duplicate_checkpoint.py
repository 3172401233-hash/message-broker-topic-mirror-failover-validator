# -*- coding: utf-8 -*-
"""Required coverage: duplicate checkpoints (and duplicate records)."""

import copy
import unittest

from mirror_validator import validate_dict
from mirror_validator.scenarios import duplicate_checkpoint_scenario


class DuplicateCheckpointTests(unittest.TestCase):
    def setUp(self):
        self.data = duplicate_checkpoint_scenario()
        self.report = validate_dict(self.data)

    def test_identical_checkpoint_rows_are_deduplicated(self):
        cp = self.report["checkpoints"]
        self.assertEqual(cp["raw_count"], 4)
        self.assertEqual(cp["deduped_count"], 2)
        self.assertEqual(len(cp["duplicate_groups"]), 1)
        group = cp["duplicate_groups"][0]
        self.assertEqual(
            (group["source_offset"], group["target_offset"],
             group["source_epoch"]),
            (6, 6, 0),
        )
        self.assertEqual(group["occurrences"], 3)
        self.assertEqual(group["ids"],
                         ["cp-inv-dup-a", "cp-inv-dup-b", "cp-inv-dup-c"])

        codes = [f["code"] for f in self.report["findings"]]
        self.assertIn("duplicate_checkpoint", codes)
        finding = next(f for f in self.report["findings"]
                       if f["code"] == "duplicate_checkpoint")
        self.assertEqual(finding["severity"], "warning")

    def test_duplicate_checkpoint_does_not_advance_recovery_point(self):
        report = self.report
        self.assertEqual(report["status"], "degraded")
        self.assertEqual(report["summary"]["severity_counts"]["error"], 0)
        self.assertEqual(report["offset_misalignments"], [])

        recovery = report["recovery_point"]
        self.assertEqual(
            (recovery["source_offset"], recovery["target_offset"],
             recovery["source_epoch"]),
            (6, 6, 0),
        )
        self.assertEqual(recovery["basis"], "consistent_checkpoint")
        self.assertEqual(recovery["safe_checkpoint"]["id"], "cp-inv-dup-a")

        deduped = [(item["id"], item["source_offset"])
                   for item in cp_deduped(report)]
        self.assertIn(("cp-inv-dup-a", 6), deduped)
        self.assertNotIn("cp-inv-dup-b", [item["id"] for item in cp_deduped(report)])

        dedup_step = next(step for step in report["recovery_order"]
                          if step["code"] == "deduplicate_checkpoints")
        self.assertTrue(dedup_step["required"])
        self.assertEqual(dedup_step["offsets"]["duplicate_groups"][0]["occurrences"], 3)

    def test_replayed_checkpoint_five_times_is_idempotent(self):
        data = copy.deepcopy(self.data)
        data["checkpoints"] = [
            {"id": "replay-%d" % index, "source_offset": 6,
             "target_offset": 6, "source_epoch": 0,
             "committed_at": "2026-12-05T03:0%d:00+08:00" % index}
            for index in range(5)
        ]
        report = validate_dict(data)
        group = report["checkpoints"]["duplicate_groups"][0]
        self.assertEqual(group["occurrences"], 5)
        self.assertEqual(report["checkpoints"]["deduped_count"], 1)
        self.assertEqual(report["recovery_point"]["source_offset"], 6)
        self.assertEqual(report["summary"]["duplicate_checkpoint_groups"], 1)

    def test_duplicate_records_alongside_duplicate_checkpoints(self):
        data = copy.deepcopy(self.data)
        data["target"]["records"].append({
            "offset": 6,
            "origin_source_offset": 3,
            "origin_epoch": 0,
            "key": "inv-3",
            "payload": "payload-inv-3",
        })
        data["target"]["end_offset"] = 7
        report = validate_dict(data)

        self.assertEqual(report["status"], "recovery_required")
        consumptions = report["duplicate_consumption"]
        exact = [item for item in consumptions if item["kind"] == "exact_duplicate"]
        self.assertEqual(len(exact), 1)
        self.assertEqual(exact[0]["source_offset"], 3)
        self.assertEqual(exact[0]["target_offsets"], [3, 6])

        mapping_codes = [f["code"] for f in report["offset_misalignments"]]
        self.assertIn("duplicate_mapping", mapping_codes)
        self.assertIn("duplicate_checkpoint",
                      [f["code"] for f in report["findings"]])

        recovery = report["recovery_point"]
        self.assertEqual((recovery["source_offset"], recovery["target_offset"]),
                         (6, 6))
        self.assertEqual(recovery["truncate_target_to"], 6)

        steps = {step["code"]: step for step in report["recovery_order"]}
        truncate = steps["truncate_target_suffix"]
        self.assertTrue(truncate["required"])
        self.assertEqual(truncate["offsets"]["truncate_target_offset"], 6)
        self.assertEqual(truncate["offsets"]["removed_target_offsets"], [6])
        self.assertLess(steps["truncate_target_suffix"]["seq"],
                        steps["resume_replication"]["seq"])


def cp_deduped(report):
    return report["checkpoints"]["deduped"]


if __name__ == "__main__":
    unittest.main()
