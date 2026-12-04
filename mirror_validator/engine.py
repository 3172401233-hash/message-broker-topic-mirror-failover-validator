# -*- coding: utf-8 -*-
"""Core validation engine for simulated topic-mirror failover scenarios.

The engine reconciles five pieces of observed evidence:

* current source log offsets + leader epochs (post-switch truth),
* actual target/mirror log records with their origin provenance,
* mirror replication progress,
* committed checkpoints (possibly duplicated or stale),
* leader-switch / failover events.

It produces a plain JSON-serializable report containing the mirror visible
range, the safe recovery point, offset misalignments, consumer-facing duplicate
consumption, skipped records and an ordered recovery runbook.
"""

from collections import OrderedDict
from typing import Any, Dict, List, Optional

from .model import Scenario, ScenarioError

SCHEMA_VERSION = "1.0"

F_DUPLICATE_CHECKPOINT = "duplicate_checkpoint"
F_CP_CONFLICT = "checkpoint_conflict"
F_CP_STALE_EPOCH = "checkpoint_epoch_stale"
F_CP_BEYOND_TARGET = "checkpoint_target_beyond_log"
F_CP_BEYOND_SOURCE = "checkpoint_source_beyond_log"
F_CP_BOUNDARY_DRIFT = "checkpoint_boundary_drift"
F_SWITCH_UNDETECTED = "leader_switch_mapping_stale"
F_STALE_EPOCH_RECORD = "stale_epoch_record"
F_SOURCE_MISSING_RECORD = "orphan_source_record"
F_DUPLICATE_MAPPING = "duplicate_mapping"
F_RECORD_SKIPPED = "record_skipped"
F_MIRROR_INTERRUPTED = "mirror_interrupted"
F_TARGET_OFFSET_GAP = "target_offset_gap"


def validate_dict(data: Dict[str, Any]) -> Dict[str, Any]:
    """Parse a scenario dict and run validation."""
    return validate_scenario(Scenario.from_dict(data))


def validate_scenario(scenario: Scenario) -> Dict[str, Any]:
    """Run the full analysis for a normalized :class:`Scenario`."""
    if not isinstance(scenario, Scenario):
        raise ScenarioError("validate_scenario expects a Scenario instance")

    findings = []  # type: List[Dict[str, Any]]

    def add(code, severity, category, message, details=None):
        finding = {
            "code": code,
            "severity": severity,
            "category": category,
            "message": message,
            "details": details or {},
        }
        findings.append(finding)
        return finding

    epochs_sorted = sorted(scenario.epochs, key=lambda item: item.start_offset)

    def epoch_at(offset):
        current = None
        for epoch_range in epochs_sorted:
            if epoch_range.start_offset <= offset:
                current = epoch_range.epoch
            else:
                break
        return current

    current_source_epoch = epochs_sorted[-1].epoch if epochs_sorted else None

    source_by_offset = {record.offset: record for record in scenario.source_records}
    target_sorted = sorted(scenario.target_records, key=lambda record: record.offset)
    target_by_offset = {record.offset: record for record in target_sorted}

    # ------------------------------------------------------------------
    # Checkpoint deduplication / conflict detection
    # ------------------------------------------------------------------
    checkpoint_groups = OrderedDict()
    for checkpoint in scenario.checkpoints:
        key = (checkpoint.source_offset, checkpoint.target_offset,
               checkpoint.source_epoch)
        group = checkpoint_groups.get(key)
        if group is None:
            group = {"key": key, "checkpoint": checkpoint,
                     "occurrences": 0, "ids": []}
            checkpoint_groups[key] = group
        group["occurrences"] += 1
        group["ids"].append(checkpoint.id)

    deduped_checkpoints = [group["checkpoint"] for group in checkpoint_groups.values()]
    duplicate_checkpoint_groups = [
        {
            "source_offset": key[0],
            "target_offset": key[1],
            "source_epoch": key[2],
            "occurrences": group["occurrences"],
            "ids": group["ids"],
        }
        for key, group in checkpoint_groups.items() if group["occurrences"] > 1
    ]
    for group in duplicate_checkpoint_groups:
        add(
            F_DUPLICATE_CHECKPOINT,
            "warning",
            "checkpoint",
            "检测到 %d 条完全相同的 checkpoint %s；已按 "
            "(source_offset,target_offset,source_epoch) 去重，恢复点不会重复推进"
            % (group["occurrences"], group["ids"]),
            group,
        )

    checkpoints_by_source = OrderedDict()
    for checkpoint in scenario.checkpoints:
        checkpoints_by_source.setdefault(checkpoint.source_offset, []).append(checkpoint)

    checkpoint_conflicts = []
    for source_offset, entries in checkpoints_by_source.items():
        variants = {(entry.target_offset, entry.source_epoch) for entry in entries}
        if len(variants) > 1:
            conflict = {
                "source_offset": source_offset,
                "entries": [
                    {
                        "id": entry.id,
                        "target_offset": entry.target_offset,
                        "source_epoch": entry.source_epoch,
                        "committed_at": entry.committed_at,
                    }
                    for entry in entries
                ],
            }
            checkpoint_conflicts.append(conflict)
            add(
                F_CP_CONFLICT,
                "error",
                "checkpoint",
                "同一 source_offset=%s 存在互相冲突的 checkpoint 映射" % source_offset,
                conflict,
            )

    # ------------------------------------------------------------------
    # Switch events: undetected failover + stale epoch checkpoints
    # ------------------------------------------------------------------
    events_sorted = sorted(scenario.switch_events, key=lambda event: event.seq)
    for event in events_sorted:
        if not event.mirror_detected:
            add(
                F_SWITCH_UNDETECTED,
                "critical",
                "offset_misalignment",
                "主集群 leader 切换（epoch %s -> %s，switch_offset=%s，"
                "truncate_to=%s）未被 mirror 检测，offset 映射仍停留在旧 epoch"
                % (event.old_epoch, event.new_epoch, event.switch_offset,
                   event.truncate_to),
                {
                    "seq": event.seq,
                    "type": event.type,
                    "at": event.at,
                    "old_epoch": event.old_epoch,
                    "new_epoch": event.new_epoch,
                    "switch_offset": event.switch_offset,
                    "truncate_to": event.truncate_to,
                    "note": event.note,
                },
            )

    stale_checkpoint_info = {}  # type: Dict[str, List[Dict[str, Any]]]
    for checkpoint in deduped_checkpoints:
        crossed_events = []
        for event in events_sorted:
            if checkpoint.source_epoch is None or event.new_epoch is None:
                continue
            if event.new_epoch <= checkpoint.source_epoch:
                continue
            boundary = (event.truncate_to
                        if event.truncate_to is not None else event.switch_offset)
            if boundary is not None and checkpoint.source_offset > boundary:
                crossed_events.append({
                    "seq": event.seq,
                    "new_epoch": event.new_epoch,
                    "truncate_to": boundary,
                })
        if crossed_events:
            stale_checkpoint_info[checkpoint.id] = crossed_events
            add(
                F_CP_STALE_EPOCH,
                "error",
                "checkpoint",
                "checkpoint %s (source=%s,target=%s,epoch=%s) 跨越切换截断点；"
                "其前缀映射对截断点之后的 offset 已失效，不能直接作为恢复点"
                % (checkpoint.id, checkpoint.source_offset, checkpoint.target_offset,
                   checkpoint.source_epoch),
                {
                    "checkpoint_id": checkpoint.id,
                    "source_offset": checkpoint.source_offset,
                    "target_offset": checkpoint.target_offset,
                    "source_epoch": checkpoint.source_epoch,
                    "crossed_events": crossed_events,
                },
            )

    # ------------------------------------------------------------------
    # Checkpoint bounds and boundary-vs-actual mapping drift
    # ------------------------------------------------------------------
    for checkpoint in deduped_checkpoints:
        if checkpoint.target_offset > scenario.target_end:
            add(
                F_CP_BEYOND_TARGET,
                "error",
                "checkpoint",
                "checkpoint %s 的 target_offset=%s 超过镜像日志末端 target_end=%s；"
                "checkpoint 声称的目标记录尚未落盘"
                % (checkpoint.id, checkpoint.target_offset, scenario.target_end),
                {
                    "checkpoint_id": checkpoint.id,
                    "target_offset": checkpoint.target_offset,
                    "target_end": scenario.target_end,
                },
            )
        if checkpoint.source_offset > scenario.source_end:
            add(
                F_CP_BEYOND_SOURCE,
                "error",
                "checkpoint",
                "checkpoint %s 的 source_offset=%s 超过当前源日志末端 source_end=%s"
                % (checkpoint.id, checkpoint.source_offset, scenario.source_end),
                {
                    "checkpoint_id": checkpoint.id,
                    "source_offset": checkpoint.source_offset,
                    "source_end": scenario.source_end,
                },
            )
        boundary_offset = checkpoint.target_offset - 1
        if checkpoint.target_offset > scenario.target_start and boundary_offset in target_by_offset:
            boundary_record = target_by_offset[boundary_offset]
            expected_source_offset = checkpoint.source_offset - 1
            epoch_mismatch = (
                checkpoint.source_epoch is not None
                and boundary_record.origin_epoch is not None
                and boundary_record.origin_epoch != checkpoint.source_epoch
            )
            if (boundary_record.origin_source_offset != expected_source_offset
                    or epoch_mismatch):
                add(
                    F_CP_BOUNDARY_DRIFT,
                    "error",
                    "offset_misalignment",
                    "checkpoint %s 边界 (%s->%s, epoch=%s) 与目标日志实际边界记录 "
                    "(target=%s -> source=%s, epoch=%s) 不一致，offset 映射错位"
                    % (checkpoint.id, checkpoint.source_offset,
                       checkpoint.target_offset, checkpoint.source_epoch,
                       boundary_record.offset,
                       boundary_record.origin_source_offset,
                       boundary_record.origin_epoch),
                    {
                        "checkpoint_id": checkpoint.id,
                        "checkpoint_boundary": {
                            "source_offset": checkpoint.source_offset,
                            "target_offset": checkpoint.target_offset,
                            "source_epoch": checkpoint.source_epoch,
                        },
                        "actual_boundary_record": {
                            "target_offset": boundary_record.offset,
                            "origin_source_offset": boundary_record.origin_source_offset,
                            "origin_epoch": boundary_record.origin_epoch,
                        },
                    },
                )

    # ------------------------------------------------------------------
    # Classify every target record against the current source log
    # ------------------------------------------------------------------
    identity_counts = OrderedDict()
    for record in target_sorted:
        identity = (record.origin_source_offset, record.origin_epoch)
        identity_counts[identity] = identity_counts.get(identity, 0) + 1

    target_rows = []  # type: List[Dict[str, Any]]
    for record in target_sorted:
        source_record = source_by_offset.get(record.origin_source_offset)
        row = {
            "target_offset": record.offset,
            "origin_source_offset": record.origin_source_offset,
            "origin_epoch": record.origin_epoch,
            "key": record.key,
            "payload": record.payload,
            "identity_count": identity_counts[(record.origin_source_offset,
                                                record.origin_epoch)],
        }
        if source_record is None:
            row["status"] = "source_missing"
            row["current_source_epoch"] = None
            add(
                F_SOURCE_MISSING_RECORD,
                "error",
                "offset_misalignment",
                "目标 offset=%s 的来源 source_offset=%s 在当前源日志中不存在"
                "（可能已被切换截断或超出源日志范围）"
                % (record.offset, record.origin_source_offset),
                {
                    "target_offset": record.offset,
                    "origin_source_offset": record.origin_source_offset,
                    "origin_epoch": record.origin_epoch,
                },
            )
        else:
            current_epoch = (source_record.epoch
                             if source_record.epoch is not None
                             else epoch_at(record.origin_source_offset))
            row["current_source_epoch"] = current_epoch
            epoch_matches = (
                record.origin_epoch is None
                or current_epoch is None
                or record.origin_epoch == current_epoch
            )
            if not epoch_matches:
                row["status"] = "stale_epoch"
                add(
                    F_STALE_EPOCH_RECORD,
                    "error",
                    "offset_misalignment",
                    "目标 offset=%s 保存的是旧 epoch=%s 的源记录 src=%s；"
                    "当前源 offset=%s 已属于 epoch=%s（offset 被新 leader 复用）"
                    % (record.offset, record.origin_epoch,
                       record.origin_source_offset, record.origin_source_offset,
                       current_epoch),
                    {
                        "target_offset": record.offset,
                        "origin_source_offset": record.origin_source_offset,
                        "origin_epoch": record.origin_epoch,
                        "current_source_epoch": current_epoch,
                    },
                )
            else:
                row["status"] = "valid"
        target_rows.append(row)

    duplicate_mappings = []  # type: List[Dict[str, Any]]
    for identity, count in identity_counts.items():
        if count < 2:
            continue
        source_offset, source_epoch = identity
        offsets = [
            record.offset for record in target_sorted
            if (record.origin_source_offset, record.origin_epoch) == identity
        ]
        duplicate_mappings.append({
            "source_offset": source_offset,
            "source_epoch": source_epoch,
            "target_offsets": offsets,
            "count": count,
        })
        add(
            F_DUPLICATE_MAPPING,
            "error",
            "offset_misalignment",
            "同一源记录 (source_offset=%s, epoch=%s) 被镜像到 %d 个目标 offset %s"
            % (source_offset, source_epoch, count, offsets),
            {
                "source_offset": source_offset,
                "source_epoch": source_epoch,
                "target_offsets": offsets,
                "count": count,
            },
        )

    # ------------------------------------------------------------------
    # Longest clean, order-preserving prefix of the target log
    # ------------------------------------------------------------------
    clean_target_offsets = []
    clean_source_offsets = []
    clean_identities = set()
    expected_target_offset = scenario.target_start
    expected_source_offset = scenario.source_start
    stop_code = None
    stop_target_offset = None

    for record in target_sorted:
        if record.offset != expected_target_offset:
            stop_code = F_TARGET_OFFSET_GAP
            stop_target_offset = record.offset
            add(
                F_TARGET_OFFSET_GAP,
                "error",
                "offset_misalignment",
                "目标日志 offset 不连续：期望 %s，实际 %s"
                % (expected_target_offset, record.offset),
                {"expected_target_offset": expected_target_offset,
                 "actual_target_offset": record.offset},
            )
            break

        source_record = source_by_offset.get(record.origin_source_offset)
        if source_record is None:
            stop_code = F_SOURCE_MISSING_RECORD
            stop_target_offset = record.offset
            break

        current_epoch = (source_record.epoch
                         if source_record.epoch is not None
                         else epoch_at(record.origin_source_offset))
        if (record.origin_epoch is not None and current_epoch is not None
                and record.origin_epoch != current_epoch):
            stop_code = F_STALE_EPOCH_RECORD
            stop_target_offset = record.offset
            break

        identity = (record.origin_source_offset, record.origin_epoch)
        if identity in clean_identities:
            stop_code = F_DUPLICATE_MAPPING
            stop_target_offset = record.offset
            break

        if record.origin_source_offset < expected_source_offset:
            stop_code = "mapping_regression"
            stop_target_offset = record.offset
            break

        if record.origin_source_offset > expected_source_offset:
            stop_code = "source_gap"
            stop_target_offset = record.offset
            break

        clean_identities.add(identity)
        clean_target_offsets.append(record.offset)
        clean_source_offsets.append(record.origin_source_offset)
        expected_target_offset = record.offset + 1
        expected_source_offset = record.origin_source_offset + 1

    clean_end_target = expected_target_offset
    clean_end_source = expected_source_offset

    # ------------------------------------------------------------------
    # Source coverage: mirrored / duplicated / missing
    # ------------------------------------------------------------------
    checkpoint_horizon = max(
        [checkpoint.source_offset for checkpoint in deduped_checkpoints],
        default=None,
    )
    fetch_position = scenario.replication.fetch_source_offset

    coverage = []  # type: List[Dict[str, Any]]
    skipped_records = []  # type: List[Dict[str, Any]]
    pending_records = []  # type: List[Dict[str, Any]]

    for source_record in sorted(scenario.source_records, key=lambda item: item.offset):
        resolved_epoch = (source_record.epoch
                          if source_record.epoch is not None
                          else epoch_at(source_record.offset))
        matching_target_offsets = []
        for target_record in target_sorted:
            if target_record.origin_source_offset != source_record.offset:
                continue
            if (target_record.origin_epoch is None or resolved_epoch is None
                    or target_record.origin_epoch == resolved_epoch):
                matching_target_offsets.append(target_record.offset)

        if not matching_target_offsets:
            coverage_status = "missing"
        elif len(matching_target_offsets) == 1:
            coverage_status = "mirrored"
        else:
            coverage_status = "duplicated"

        coverage.append({
            "source_offset": source_record.offset,
            "source_epoch": resolved_epoch,
            "key": source_record.key,
            "status": coverage_status,
            "target_offsets": matching_target_offsets,
        })

        if coverage_status != "missing":
            continue

        claimed_by_checkpoint = (
            checkpoint_horizon is not None
            and source_record.offset < checkpoint_horizon
        )
        fetched = (
            fetch_position is not None
            and source_record.offset < fetch_position
        )
        stale_claim = any(
            checkpoint.source_offset > source_record.offset
            and checkpoint.id in stale_checkpoint_info
            for checkpoint in deduped_checkpoints
        )

        if claimed_by_checkpoint or fetched:
            reason = ("claimed_by_stale_epoch_checkpoint" if stale_claim
                      else "claimed_by_checkpoint" if claimed_by_checkpoint
                      else "fetched_but_not_applied")
            skip_entry = {
                "source_offset": source_record.offset,
                "source_epoch": resolved_epoch,
                "key": source_record.key,
                "reason": reason,
                "checkpoint_horizon": checkpoint_horizon,
                "fetch_source_offset": fetch_position,
                "stale_checkpoint_claim": stale_claim,
            }
            skipped_records.append(skip_entry)
            add(
                F_RECORD_SKIPPED,
                "error" if claimed_by_checkpoint else "warning",
                "record_skip",
                "源记录 src=%s (epoch=%s) 在 mirror 声称/已拉取范围内但目标日志"
                "没有有效镜像副本，消费者将跳过该记录（reason=%s）"
                % (source_record.offset, resolved_epoch, reason),
                skip_entry,
            )
        else:
            pending_records.append({
                "source_offset": source_record.offset,
                "source_epoch": resolved_epoch,
                "key": source_record.key,
                "reason": "interrupted_before_fetch"
                if scenario.replication.interruption is not None
                else "not_yet_replicated",
            })

    # ------------------------------------------------------------------
    # Consumer read-window simulation -> duplicate consumption
    # ------------------------------------------------------------------
    consumer = scenario.consumer
    window_records = [
        record for record in target_sorted
        if record.offset >= consumer.start_target_offset
    ]
    duplicate_consumption = []  # type: List[Dict[str, Any]]

    exact_groups = OrderedDict()
    for record in window_records:
        identity = (record.origin_source_offset, record.origin_epoch)
        exact_groups.setdefault(identity, []).append(record.offset)
    for identity, offsets in exact_groups.items():
        if len(offsets) < 2:
            continue
        source_offset, source_epoch = identity
        duplicate_consumption.append({
            "kind": "exact_duplicate",
            "consumer_group": consumer.group,
            "consumer_start_target_offset": consumer.start_target_offset,
            "source_offset": source_offset,
            "source_epoch": source_epoch,
            "target_offsets": offsets,
            "delivery_count": len(offsets),
            "first_target_offset": offsets[0],
            "impact": "消费者在同一读取窗口内收到同一逻辑记录 %d 次（至少一次"
                      "投递后未去重/恢复时未截断重复后缀）" % len(offsets),
        })

    offset_groups = OrderedDict()
    for record in window_records:
        offset_groups.setdefault(record.origin_source_offset, []).append(record)
    for source_offset, records in offset_groups.items():
        epochs = sorted({
            record.origin_epoch for record in records
            if record.origin_epoch is not None
        })
        if len(epochs) > 1:
            offsets = [record.offset for record in records]
            duplicate_consumption.append({
                "kind": "epoch_reuse_collision",
                "consumer_group": consumer.group,
                "consumer_start_target_offset": consumer.start_target_offset,
                "source_offset": source_offset,
                "source_epochs": epochs,
                "target_offsets": offsets,
                "delivery_count": len(offsets),
                "first_target_offset": offsets[0],
                "impact": "同一 source offset 在不同 leader epoch 下被复用；"
                          "旧的 offset-only 映射无法区分两代记录，消费者会"
                          "重复读取或错序消费",
            })

    # ------------------------------------------------------------------
    # Interruption / lag assessment
    # ------------------------------------------------------------------
    interruption_data = scenario.replication.interruption
    interruption_info = None
    if interruption_data is not None or scenario.replication.state in ("interrupted", "stalled"):
        interruption_info = {
            "state": scenario.replication.state,
            "fetch_source_offset": fetch_position,
            "applied_source_offset": scenario.replication.applied_source_offset,
            "applied_target_offset": scenario.replication.applied_target_offset,
            "at_source_offset": (interruption_data.at_source_offset
                                 if interruption_data is not None else None),
            "reason": interruption_data.reason if interruption_data is not None else "",
            "partial_batch": (interruption_data.partial_batch
                              if interruption_data is not None else False),
            "resumable": (interruption_data.resumable
                          if interruption_data is not None else True),
        }
        add(
            F_MIRROR_INTERRUPTED,
            "warning",
            "replication",
            "mirror 复制中断（state=%s%s）：%s；部分批次边界已纳入对账，"
            "恢复位置以 clean prefix 为准"
            % (scenario.replication.state,
               "，partial_batch" if interruption_info["partial_batch"] else "",
               interruption_info["reason"] or "未提供原因"),
            interruption_info,
        )

    lag_source_offsets = max(
        0,
        scenario.source_end - (fetch_position
                               if fetch_position is not None else clean_end_source),
    )

    # ------------------------------------------------------------------
    # Visible range + recovery point
    # ------------------------------------------------------------------
    valid_target_offsets = [row["target_offset"] for row in target_rows
                            if row["status"] == "valid"]
    bad_target_offsets = [row["target_offset"] for row in target_rows
                           if row["status"] in ("stale_epoch", "source_missing")]
    duplicate_extra_offsets = [
        offset for mapping in duplicate_mappings
        for offset in mapping["target_offsets"][1:]
    ]
    covered_source_offsets = [
        row["source_offset"] for row in coverage
        if row["status"] in ("mirrored", "duplicated")
    ]

    visible_range = {
        "target_physical": {
            "start": scenario.target_start,
            "end": scenario.target_end,
            "count": len(target_sorted),
            "offsets": [record.offset for record in target_sorted],
        },
        "consumer_window": {
            "group": consumer.group,
            "start": consumer.start_target_offset,
            "end": scenario.target_end,
        },
        "clean_prefix": {
            "target_start": scenario.target_start,
            "target_end": clean_end_target,
            "source_start": scenario.source_start,
            "source_end": clean_end_source,
            "target_offsets": clean_target_offsets,
            "source_offsets": clean_source_offsets,
            "stop_code": stop_code,
            "stop_target_offset": stop_target_offset,
        },
        "valid_target_offsets": valid_target_offsets,
        "stale_or_orphan_target_offsets": bad_target_offsets,
        "duplicate_extra_target_offsets": duplicate_extra_offsets,
        "covered_source_offsets": covered_source_offsets,
        "best_effort_source_span": {
            "start": min(covered_source_offsets) if covered_source_offsets else None,
            "end": (max(covered_source_offsets) + 1) if covered_source_offsets else None,
        },
        "replication_lag_source_offsets": lag_source_offsets,
    }

    recovery_epoch = epoch_at(clean_end_source)
    if recovery_epoch is None:
        recovery_epoch = current_source_epoch

    blocking_codes = {
        finding["code"] for finding in findings
        if finding["severity"] in ("error", "critical")
    }

    usable_checkpoints = []
    for checkpoint in deduped_checkpoints:
        if checkpoint.id in stale_checkpoint_info:
            continue
        if checkpoint.target_offset > scenario.target_end:
            continue
        if checkpoint.source_offset > scenario.source_end:
            continue
        usable_checkpoints.append(checkpoint)

    safe_checkpoint = None
    if usable_checkpoints:
        latest_checkpoint = sorted(
            usable_checkpoints,
            key=lambda item: (item.source_offset, item.target_offset),
        )[-1]
        safe_checkpoint = {
            "id": latest_checkpoint.id,
            "source_offset": latest_checkpoint.source_offset,
            "target_offset": latest_checkpoint.target_offset,
            "source_epoch": latest_checkpoint.source_epoch,
            "committed_at": latest_checkpoint.committed_at,
        }

    recovery_point = {
        "source_offset": clean_end_source,
        "target_offset": clean_end_target,
        "source_epoch": recovery_epoch,
        "basis": "clean_prefix_reconciliation",
        "truncate_target_to": clean_end_target,
        "safe_checkpoint": safe_checkpoint,
    }
    if (safe_checkpoint is not None
            and safe_checkpoint["source_offset"] == clean_end_source
            and safe_checkpoint["target_offset"] == clean_end_target
            and not blocking_codes):
        recovery_point["basis"] = "consistent_checkpoint"
        recovery_point["checkpoint_id"] = safe_checkpoint["id"]

    # ------------------------------------------------------------------
    # Status + recovery runbook
    # ------------------------------------------------------------------
    severity_counts = {"critical": 0, "error": 0, "warning": 0, "info": 0}
    for finding in findings:
        severity_counts[finding["severity"]] = (
            severity_counts.get(finding["severity"], 0) + 1
        )
    if severity_counts["critical"] or severity_counts["error"]:
        status = "recovery_required"
    elif severity_counts["warning"]:
        status = "degraded"
    else:
        status = "healthy"

    recovery_order = _build_recovery_order(
        status=status,
        scenario=scenario,
        findings=findings,
        events=events_sorted,
        duplicate_checkpoint_groups=duplicate_checkpoint_groups,
        checkpoint_conflicts=checkpoint_conflicts,
        stale_checkpoint_info=stale_checkpoint_info,
        duplicate_mappings=duplicate_mappings,
        skipped_records=skipped_records,
        interruption_info=interruption_info,
        clean_end_target=clean_end_target,
        clean_end_source=clean_end_source,
        target_end=scenario.target_end,
        recovery_point=recovery_point,
        current_source_epoch=current_source_epoch,
        stop_code=stop_code,
    )

    offset_misalignments = [
        finding for finding in findings
        if finding["category"] == "offset_misalignment"
    ]

    report = {
        "schema_version": SCHEMA_VERSION,
        "tool": "mirror_validator",
        "simulated": True,
        "topic": scenario.topic,
        "partition": scenario.partition,
        "status": status,
        "summary": {
            "findings": len(findings),
            "severity_counts": severity_counts,
            "offset_misalignments": len(offset_misalignments),
            "duplicate_consumption": len(duplicate_consumption),
            "duplicate_mapping_groups": len(duplicate_mappings),
            "skipped_records": len(skipped_records),
            "pending_records": len(pending_records),
            "stale_or_orphan_target_records": len(bad_target_offsets),
            "duplicate_checkpoint_groups": len(duplicate_checkpoint_groups),
            "checkpoint_conflicts": len(checkpoint_conflicts),
            "replication_lag_source_offsets": lag_source_offsets,
        },
        "epoch_state": {
            "current_source_epoch": current_source_epoch,
            "epochs": [
                {"epoch": item.epoch, "start_offset": item.start_offset}
                for item in epochs_sorted
            ],
            "switch_events": [
                {
                    "seq": event.seq,
                    "type": event.type,
                    "at": event.at,
                    "old_epoch": event.old_epoch,
                    "new_epoch": event.new_epoch,
                    "switch_offset": event.switch_offset,
                    "truncate_to": event.truncate_to,
                    "mirror_detected": event.mirror_detected,
                    "note": event.note,
                }
                for event in events_sorted
            ],
        },
        "visible_range": visible_range,
        "recovery_point": recovery_point,
        "checkpoints": {
            "raw_count": len(scenario.checkpoints),
            "deduped_count": len(deduped_checkpoints),
            "deduped": [
                {
                    "id": checkpoint.id,
                    "source_offset": checkpoint.source_offset,
                    "target_offset": checkpoint.target_offset,
                    "source_epoch": checkpoint.source_epoch,
                    "committed_at": checkpoint.committed_at,
                }
                for checkpoint in deduped_checkpoints
            ],
            "duplicate_groups": duplicate_checkpoint_groups,
            "conflicts": checkpoint_conflicts,
            "stale_ids": sorted(stale_checkpoint_info.keys()),
            "safe_checkpoint": safe_checkpoint,
        },
        "mapping": {
            "target_records": target_rows,
            "source_coverage": coverage,
            "duplicate_mappings": duplicate_mappings,
        },
        "offset_misalignments": offset_misalignments,
        "duplicate_consumption": duplicate_consumption,
        "skipped_records": skipped_records,
        "pending_records": pending_records,
        "replication": interruption_info,
        "recovery_order": recovery_order,
        "findings": findings,
    }
    return report


def _step(seq, code, title, detail, required, offsets=None):
    return {
        "seq": seq,
        "code": code,
        "title": title,
        "detail": detail,
        "required": bool(required),
        "offsets": offsets or {},
    }


def _build_recovery_order(status, scenario, findings, events,
                          duplicate_checkpoint_groups, checkpoint_conflicts,
                          stale_checkpoint_info, duplicate_mappings,
                          skipped_records, interruption_info,
                          clean_end_target, clean_end_source, target_end,
                          recovery_point, current_source_epoch, stop_code):
    steps = []  # type: List[Dict[str, Any]]
    seq = 0

    def add(code, title, detail, required=True, offsets=None):
        nonlocal seq
        seq += 1
        steps.append(_step(seq, code, title, detail, required, offsets))

    if status == "healthy":
        add(
            "resume_replication",
            "从一致 checkpoint 继续镜像",
            "映射与 checkpoint 一致，直接从恢复点 source=%s/target=%s/epoch=%s 继续"
            % (recovery_point["source_offset"], recovery_point["target_offset"],
               recovery_point["source_epoch"]),
            True,
            {
                "source_offset": recovery_point["source_offset"],
                "target_offset": recovery_point["target_offset"],
                "source_epoch": recovery_point["source_epoch"],
            },
        )
        add(
            "verify_and_resume_consumers",
            "校验覆盖并恢复消费者",
            "重新运行校验确认无错位/重复/跳过，然后恢复消费者组位点",
            True,
        )
        return steps

    has_switch = bool(events)
    has_stale_epoch = bool(stale_checkpoint_info) or any(
        finding["code"] in (F_STALE_EPOCH_RECORD, F_SWITCH_UNDETECTED)
        for finding in findings
    )
    has_checkpoint_issue = bool(duplicate_checkpoint_groups or checkpoint_conflicts)
    has_mapping_drift = any(
        finding["category"] == "offset_misalignment" for finding in findings
    )
    needs_truncate = stop_code is not None and clean_end_target < target_end
    removed_offsets = [
        record.offset for record in sorted(scenario.target_records,
                                            key=lambda item: item.offset)
        if record.offset >= clean_end_target
    ]

    add(
        "stop_mirror_writes",
        "暂停 mirror 写入与消费者",
        "先停止 mirror 追加并暂停受影响消费者组，避免恢复期间继续产生重复或错位记录",
        True,
        {"consumer_group": scenario.consumer.group},
    )
    add(
        "confirm_leader_epoch",
        "确认主集群切换事件与当前 leader epoch",
        ("共 %d 个切换事件；当前源 epoch=%s；以切换事件的 switch_offset/"
         "truncate_to 作为 epoch 围栏边界" % (len(events), current_source_epoch))
        if has_switch else "场景中没有切换事件，按当前源日志 epoch 对账",
        has_switch or has_stale_epoch,
        {
            "current_source_epoch": current_source_epoch,
            "switch_events": [
                {"seq": event.seq, "new_epoch": event.new_epoch,
                 "switch_offset": event.switch_offset,
                 "truncate_to": event.truncate_to,
                 "mirror_detected": event.mirror_detected}
                for event in events
            ],
        },
    )
    add(
        "deduplicate_checkpoints",
        "去重并校验 checkpoint",
        ("原始 checkpoint %d 条，重复组 %d 个，冲突 %d 个；去重后只保留唯一 "
         "(source_offset,target_offset,source_epoch) 边界"
         % (len(scenario.checkpoints), len(duplicate_checkpoint_groups),
            len(checkpoint_conflicts)))
        if scenario.checkpoints else "未提供 checkpoint",
        has_checkpoint_issue or bool(scenario.checkpoints),
        {
            "duplicate_groups": duplicate_checkpoint_groups,
            "conflicts": checkpoint_conflicts,
        },
    )
    add(
        "invalidate_stale_checkpoints",
        "作废跨越截断点的旧 epoch checkpoint",
        ("以下 checkpoint 属于旧 epoch 且越过切换截断点，禁止作为续传位点：%s；"
         "可保留的安全 checkpoint 见 recovery_point.safe_checkpoint"
         % sorted(stale_checkpoint_info.keys()))
        if stale_checkpoint_info else "没有需要作废的旧 epoch checkpoint",
        bool(stale_checkpoint_info),
        {"stale_checkpoint_ids": sorted(stale_checkpoint_info.keys())},
    )
    add(
        "reconcile_offset_mapping",
        "用目标记录来源元数据对账 offset 映射",
        "按 (origin_source_offset, origin_epoch) 对齐当前源日志："
        "干净前缀 target[0,%s) <-> source[0,%s)，停止原因=%s；"
        "发现重复映射组 %d 个、跳过记录 %d 条"
        % (clean_end_target, clean_end_source, stop_code,
           len(duplicate_mappings), len(skipped_records)),
        has_mapping_drift or bool(duplicate_mappings) or bool(skipped_records),
        {
            "clean_target_end": clean_end_target,
            "clean_source_end": clean_end_source,
            "stop_code": stop_code,
        },
    )
    add(
        "truncate_target_suffix",
        "截断镜像目标日志的异常后缀",
        ("将目标日志截断到 target_offset=%s，移除 %d 条旧 epoch/重复/越界记录 %s，"
         "使镜像日志回到与当前源一致的干净前缀"
         % (clean_end_target, len(removed_offsets), removed_offsets))
        if needs_truncate else
        "目标日志没有超出干净前缀的异常后缀，无需截断（中断产生的部分批次已包含在干净前缀中）",
        needs_truncate,
        {
            "truncate_target_offset": clean_end_target,
            "removed_target_offsets": removed_offsets,
            "removed_count": len(removed_offsets),
            "stop_code": stop_code,
        },
    )
    add(
        "rebuild_offset_mapping",
        "重建带 epoch 围栏的 offset 映射",
        "以保留的干净前缀重建 source (offset,epoch) -> target offset 映射，"
        "映射键必须包含 leader epoch，避免 offset 复用后命中旧映射",
        has_mapping_drift or has_stale_epoch or bool(duplicate_mappings),
        {"mapping_key": "(source_offset, source_epoch)",
         "clean_target_end": clean_end_target},
    )
    add(
        "resume_replication",
        "从恢复点续传复制",
        "从 recovery_point 续传：source_offset=%s (epoch=%s) 对应 target_offset=%s；"
        "补齐 %d 条缺失源记录，直到 source_end=%s"
        % (recovery_point["source_offset"], recovery_point["source_epoch"],
           recovery_point["target_offset"],
           max(0, scenario.source_end - recovery_point["source_offset"]),
           scenario.source_end),
        True,
        {
            "source_offset": recovery_point["source_offset"],
            "target_offset": recovery_point["target_offset"],
            "source_epoch": recovery_point["source_epoch"],
            "source_end": scenario.source_end,
            "interruption": interruption_info,
        },
    )
    add(
        "verify_and_resume_consumers",
        "复跑校验并恢复消费者",
        "重新运行 python -m mirror_validator 确认 offset 错位/重复消费/跳过均清零，"
        "再按校验后的目标位点恢复消费者组 %s" % scenario.consumer.group,
        True,
        {"consumer_group": scenario.consumer.group},
    )
    return steps
