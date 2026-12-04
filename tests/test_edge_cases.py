# -*- coding: utf-8 -*-
"""Additional edge cases: checkpoint conflicts, orphan records, clean switch."""

import copy
import unittest

from mirror_validator import validate_dict
from mirror_validator.scenarios import healthy_scenario


class CheckpointConflictTests(unittest.TestCase):
    def test_conflicting_checkpoints_for_same_source_offset(self):
        data = copy.deepcopy(healthy_scenario())
        data["checkpoints"] = [
            {"id": "cp-conflict-a", "source_offset": 5, "target_offset": 5,
             "source_epoch": 0, "committed_at": "2026-12-05T04:00:00+08:00"},
            {"id": "cp-conflict-b", "source_offset": 5, "target_offset": 6,
             "source_epoch": 0, "committed_at": "2026-12-05T04:01:00+08:00"},
        ]
        report = validate_dict(data)

        self.assertEqual(report["status"], "recovery_required")
        codes = [f["code"] for f in report["findings"]]
        self.assertIn("checkpoint_conflict", codes)
        self.assertIn("checkpoint_boundary_drift", codes)
        self.assertEqual(len(report["checkpoints"]["conflicts"]), 1)
        conflict = report["checkpoints"]["conflicts"][0]
        self.assertEqual(conflict["source_offset"], 5)
        self.assertEqual(len(conflict["entries"]), 2)
        self.assertEqual(report["checkpoints"]["deduped_count"], 2)


class OrphanRecordTests(unittest.TestCase):
    def test_target_record_pointing_to_missing_source_offset(self):
        data = copy.deepcopy(healthy_scenario())
        data["target"]["records"][9]["origin_source_offset"] = 99

        report = validate_dict(data)
        codes = [f["code"] for f in report["findings"]]
        self.assertIn("orphan_source_record", codes)

        clean = report["visible_range"]["clean_prefix"]
        self.assertEqual(clean["stop_code"], "orphan_source_record")
        self.assertEqual(clean["stop_target_offset"], 9)
        self.assertEqual((clean["target_end"], clean["source_end"]), (9, 9))

        self.assertEqual([item["source_offset"]
                          for item in report["skipped_records"]], [9])

        truncate = next(step for step in report["recovery_order"]
                        if step["code"] == "truncate_target_suffix")
        self.assertTrue(truncate["required"])
        self.assertEqual(truncate["offsets"]["truncate_target_offset"], 9)
        self.assertEqual(truncate["offsets"]["removed_target_offsets"], [9])


class CleanDetectedSwitchTests(unittest.TestCase):
    def test_detected_clean_epoch_switch_is_healthy(self):
        data = {
            "schema_version": "1.0",
            "simulated": True,
            "topic": "orders",
            "partition": 0,
            "consumer": {"group": "readers", "start_target_offset": 0},
            "source": {
                "start_offset": 0,
                "end_offset": 8,
                "epochs": [
                    {"epoch": 0, "start_offset": 0},
                    {"epoch": 1, "start_offset": 5},
                ],
                "records": [
                    {"offset": i, "epoch": 0, "key": "k%d" % i,
                     "payload": "p%d" % i} for i in range(5)
                ] + [
                    {"offset": i, "epoch": 1, "key": "k%d" % i,
                     "payload": "new-p%d" % i} for i in range(5, 8)
                ],
            },
            "target": {
                "start_offset": 0,
                "end_offset": 8,
                "records": [
                    {"offset": i, "origin_source_offset": i,
                     "origin_epoch": 0 if i < 5 else 1,
                     "key": "k%d" % i, "payload": "p%d" % i}
                    for i in range(8)
                ],
            },
            "replication": {
                "state": "caught_up",
                "fetch_source_offset": 8,
            },
            "checkpoints": [
                {"id": "cp-clean", "source_offset": 8, "target_offset": 8,
                 "source_epoch": 1, "committed_at": "2026-12-05T05:00:00+08:00"}
            ],
            "switch_events": [
                {"seq": 1, "type": "leader_switch",
                 "at": "2026-12-05T04:50:00+08:00",
                 "old_epoch": 0, "new_epoch": 1,
                 "switch_offset": 5, "truncate_to": 5,
                 "mirror_detected": True,
                 "note": "模拟干净切换：mirror 已按 epoch 围栏更新映射"}
            ],
        }

        report = validate_dict(data)
        self.assertEqual(report["status"], "healthy",
                         msg=[f["message"] for f in report["findings"]])
        self.assertEqual(report["findings"], [])
        recovery = report["recovery_point"]
        self.assertEqual(
            (recovery["source_offset"], recovery["target_offset"],
             recovery["source_epoch"]),
            (8, 8, 1),
        )
        self.assertEqual(recovery["basis"], "consistent_checkpoint")


if __name__ == "__main__":
    unittest.main()
