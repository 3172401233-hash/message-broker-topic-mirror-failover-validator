# -*- coding: utf-8 -*-
"""Required coverage: primary leader switch with stale offset mapping.

The canonical scenario exercises: undetected failover, epoch reuse, truncated
old-epoch records, an exact duplicate mirror copy, epoch-reuse consumer
collisions, skipped new-epoch records and the full recovery runbook.
"""

import copy
import json
import unittest

from mirror_validator import validate_dict
from mirror_validator.scenarios import leader_switch_scenario


def codes(report):
    return [finding["code"] for finding in report["findings"]]


def step_map(report):
    return {step["code"]: step for step in report["recovery_order"]}


class LeaderSwitchTests(unittest.TestCase):
    def setUp(self):
        self.data = leader_switch_scenario()
        self.report = validate_dict(self.data)

    def test_status_and_root_cause_finding(self):
        report = self.report
        self.assertTrue(report["simulated"])
        self.assertEqual(report["status"], "recovery_required")
        self.assertIn("leader_switch_mapping_stale", codes(report))
        root = next(f for f in report["findings"]
                    if f["code"] == "leader_switch_mapping_stale")
        self.assertEqual(root["severity"], "critical")
        self.assertEqual(root["details"]["new_epoch"], 1)
        self.assertEqual(root["details"]["truncate_to"], 8)

    def test_visible_range_stops_at_first_old_epoch_record(self):
        clean = self.report["visible_range"]["clean_prefix"]
        self.assertEqual((clean["target_start"], clean["target_end"]), (0, 8))
        self.assertEqual((clean["source_start"], clean["source_end"]), (0, 8))
        self.assertEqual(clean["target_offsets"], list(range(8)))
        self.assertEqual(clean["source_offsets"], list(range(8)))
        self.assertEqual(clean["stop_code"], "stale_epoch_record")
        self.assertEqual(clean["stop_target_offset"], 8)

        visible = self.report["visible_range"]
        self.assertEqual(visible["stale_or_orphan_target_offsets"], [8, 9, 10])
        self.assertEqual(visible["duplicate_extra_target_offsets"], [13])
        self.assertEqual(visible["target_physical"]["end"], 14)

    def test_recovery_point_is_epoch_fence_boundary(self):
        recovery = self.report["recovery_point"]
        self.assertEqual(
            (recovery["source_offset"], recovery["target_offset"],
             recovery["source_epoch"]),
            (8, 8, 1),
        )
        self.assertEqual(recovery["basis"], "clean_prefix_reconciliation")
        self.assertEqual(recovery["truncate_target_to"], 8)
        self.assertIsNone(recovery["safe_checkpoint"])
        self.assertEqual(self.report["epoch_state"]["current_source_epoch"], 1)

    def test_offset_misalignment_lists_old_epoch_and_boundary_drift(self):
        mis_codes = [item["code"] for item in self.report["offset_misalignments"]]
        self.assertIn("stale_epoch_record", mis_codes)
        self.assertIn("duplicate_mapping", mis_codes)
        self.assertIn("checkpoint_boundary_drift", mis_codes)

        stale = [f for f in self.report["offset_misalignments"]
                 if f["code"] == "stale_epoch_record"]
        stale_targets = sorted(f["details"]["target_offset"] for f in stale)
        self.assertEqual(stale_targets, [8, 9, 10])
        for finding in stale:
            self.assertEqual(finding["details"]["origin_epoch"], 0)
            self.assertEqual(finding["details"]["current_source_epoch"], 1)

        drift = next(f for f in self.report["offset_misalignments"]
                     if f["code"] == "checkpoint_boundary_drift")
        self.assertEqual(drift["details"]["checkpoint_id"], "cp-002-stale")

    def test_stale_checkpoints_invalidated(self):
        cp_section = self.report["checkpoints"]
        self.assertEqual(cp_section["raw_count"], 3)
        self.assertEqual(cp_section["deduped_count"], 2)
        self.assertEqual(set(cp_section["stale_ids"]),
                         {"cp-001", "cp-002-stale"})
        stale_cp_findings = [f for f in self.report["findings"]
                             if f["code"] == "checkpoint_epoch_stale"]
        self.assertEqual(len(stale_cp_findings), 2)

    def test_duplicate_consumption_detects_exact_copy_and_epoch_reuse(self):
        consumptions = self.report["duplicate_consumption"]
        exact = [item for item in consumptions if item["kind"] == "exact_duplicate"]
        self.assertEqual(len(exact), 1)
        self.assertEqual(exact[0]["source_offset"], 8)
        self.assertEqual(exact[0]["source_epoch"], 1)
        self.assertEqual(exact[0]["target_offsets"], [11, 13])
        self.assertEqual(exact[0]["delivery_count"], 2)

        collisions = [item for item in consumptions
                      if item["kind"] == "epoch_reuse_collision"]
        collision_by_src = {item["source_offset"]: item for item in collisions}
        self.assertEqual(set(collision_by_src), {8, 9})
        self.assertEqual(collision_by_src[8]["source_epochs"], [0, 1])
        self.assertEqual(collision_by_src[8]["target_offsets"], [8, 11, 13])
        self.assertEqual(collision_by_src[9]["target_offsets"], [9, 12])

    def test_skipped_records_are_new_epoch_offsets_without_valid_copy(self):
        skipped = self.report["skipped_records"]
        self.assertEqual([item["source_offset"] for item in skipped], [10, 11])
        self.assertTrue(all(item["stale_checkpoint_claim"] for item in skipped))
        self.assertTrue(all(item["reason"] == "claimed_by_stale_epoch_checkpoint"
                            for item in skipped))
        self.assertEqual(self.report["pending_records"], [])

    def test_source_coverage_statuses(self):
        coverage = {row["source_offset"]: row for row in self.report["mapping"]["source_coverage"]}
        self.assertEqual(coverage[0]["status"], "mirrored")
        self.assertEqual(coverage[7]["status"], "mirrored")
        self.assertEqual(coverage[8]["status"], "duplicated")
        self.assertEqual(coverage[8]["target_offsets"], [11, 13])
        self.assertEqual(coverage[9]["status"], "mirrored")
        self.assertEqual(coverage[9]["target_offsets"], [12])
        self.assertEqual(coverage[10]["status"], "missing")
        self.assertEqual(coverage[11]["status"], "missing")

    def test_recovery_order_is_ordered_and_uses_concrete_offsets(self):
        order = self.report["recovery_order"]
        ordered_codes = [step["code"] for step in order]
        self.assertEqual(
            ordered_codes,
            ["stop_mirror_writes", "confirm_leader_epoch",
             "deduplicate_checkpoints", "invalidate_stale_checkpoints",
             "reconcile_offset_mapping", "truncate_target_suffix",
             "rebuild_offset_mapping", "resume_replication",
             "verify_and_resume_consumers"],
        )
        index = {code: i for i, code in enumerate(ordered_codes)}
        self.assertLess(index["confirm_leader_epoch"],
                       index["truncate_target_suffix"])
        self.assertLess(index["truncate_target_suffix"],
                       index["resume_replication"])
        self.assertLess(index["resume_replication"],
                       index["verify_and_resume_consumers"])

        truncate = step_map(self.report)["truncate_target_suffix"]
        self.assertTrue(truncate["required"])
        self.assertEqual(truncate["offsets"]["truncate_target_offset"], 8)
        self.assertEqual(truncate["offsets"]["removed_target_offsets"],
                         [8, 9, 10, 11, 12, 13])
        self.assertEqual(truncate["offsets"]["removed_count"], 6)

        resume = step_map(self.report)["resume_replication"]
        self.assertTrue(resume["required"])
        self.assertEqual(resume["offsets"]["source_offset"], 8)
        self.assertEqual(resume["offsets"]["target_offset"], 8)
        self.assertEqual(resume["offsets"]["source_epoch"], 1)

    def test_consumer_window_scopes_duplicate_detection(self):
        data = copy.deepcopy(self.data)
        data["consumer"]["start_target_offset"] = 11
        report = validate_dict(data)
        consumptions = report["duplicate_consumption"]
        self.assertEqual([item["kind"] for item in consumptions],
                         ["exact_duplicate"])
        self.assertEqual(consumptions[0]["target_offsets"], [11, 13])

        data["consumer"]["start_target_offset"] = 14
        report = validate_dict(data)
        self.assertEqual(report["duplicate_consumption"], [])
        self.assertEqual(report["status"], "recovery_required")

    def test_report_is_json_serializable(self):
        encoded = json.dumps(self.report, ensure_ascii=False)
        self.assertIn("leader_switch", encoded)
        reparsed = json.loads(encoded)
        self.assertEqual(reparsed["recovery_point"]["source_epoch"], 1)


if __name__ == "__main__":
    unittest.main()
