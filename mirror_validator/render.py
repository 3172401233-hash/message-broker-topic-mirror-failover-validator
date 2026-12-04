# -*- coding: utf-8 -*-
"""Text/JSON rendering for validation reports."""

import json
from typing import Any, Dict


def render_json(report: Dict[str, Any]) -> str:
    """Serialize a report to pretty JSON (UTF-8, non-ASCII preserved)."""
    return json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n"


def _fmt_offsets(offsets, limit=18):
    values = list(offsets)
    if len(values) <= limit:
        return "[" + ", ".join(str(value) for value in values) + "]"
    head = ", ".join(str(value) for value in values[:limit])
    return "[%s, ... 共 %d 个]" % (head, len(values))


def _finding_line(finding):
    return "  - [%s/%s] %s" % (
        finding["severity"].upper(), finding["code"], finding["message"])


def render_text(report: Dict[str, Any]) -> str:
    """Render a human-readable Chinese audit report."""
    lines = []
    width = 78
    rule = "=" * width
    thin = "-" * width

    lines.append(rule)
    lines.append("Topic Mirror 故障切换 Offset 校验报告")
    lines.append("⚠ 声明：本报告所有 topic / 集群 / offset / leader epoch / "
                 "checkpoint / 切换事件均为模拟数据，不连接真实集群。")
    lines.append("topic=%s partition=%s 状态=%s"
                 % (report["topic"], report["partition"], report["status"]))
    lines.append(rule)

    summary = report["summary"]
    counts = summary["severity_counts"]
    lines.append(
        "概要: findings=%d (critical=%d error=%d warning=%d) | "
        "offset错位=%d 重复消费=%d 跳过=%d 待复制=%d"
        % (summary["findings"], counts["critical"], counts["error"],
           counts["warning"], summary["offset_misalignments"],
           summary["duplicate_consumption"], summary["skipped_records"],
           summary["pending_records"]))

    visible = report["visible_range"]
    physical = visible["target_physical"]
    clean = visible["clean_prefix"]
    lines.append("")
    lines.append("[镜像可见范围]")
    lines.append("  目标物理日志 : target offset [%s, %s)，共 %d 条"
                 % (physical["start"], physical["end"], physical["count"]))
    window = visible["consumer_window"]
    lines.append("  消费者读取窗口: group=%s target [%s, %s)"
                 % (window["group"], window["start"], window["end"]))
    lines.append("  一致干净前缀 : target [%s, %s) <-> source [%s, %s)"
                 % (clean["target_start"], clean["target_end"],
                    clean["source_start"], clean["source_end"]))
    if clean["stop_code"]:
        lines.append("  前缀停止原因 : %s @ target_offset=%s"
                     % (clean["stop_code"], clean["stop_target_offset"]))
    lines.append("  有效目标offset: %s"
                 % _fmt_offsets(visible["valid_target_offsets"]))
    if visible["stale_or_orphan_target_offsets"]:
        lines.append("  旧epoch/孤儿  : %s"
                     % _fmt_offsets(visible["stale_or_orphan_target_offsets"]))
    if visible["duplicate_extra_target_offsets"]:
        lines.append("  重复多余副本  : %s"
                     % _fmt_offsets(visible["duplicate_extra_target_offsets"]))
    span = visible["best_effort_source_span"]
    if span["start"] is not None:
        lines.append("  源覆盖跨度    : source [%s, %s)（含错位放置的有效副本）"
                     % (span["start"], span["end"]))
    lines.append("  复制滞后      : %d 个 source offset"
                 % visible["replication_lag_source_offsets"])

    rp = report["recovery_point"]
    lines.append("")
    lines.append("[恢复点]")
    lines.append("  source_offset=%s  target_offset=%s  source_epoch=%s  依据=%s"
                 % (rp["source_offset"], rp["target_offset"],
                    rp["source_epoch"], rp["basis"]))
    lines.append("  建议截断目标到: target_offset=%s" % rp["truncate_target_to"])
    if rp["safe_checkpoint"]:
        cp = rp["safe_checkpoint"]
        lines.append("  可用 checkpoint: id=%s src=%s tgt=%s epoch=%s"
                     % (cp["id"], cp["source_offset"], cp["target_offset"],
                        cp["source_epoch"]))
    else:
        lines.append("  可用 checkpoint: 无（现有 checkpoint 均越过 epoch 截断点或超出日志末端）")

    lines.append("")
    lines.append("[Offset 错位] (%d 项)" % len(report["offset_misalignments"]))
    if report["offset_misalignments"]:
        for finding in report["offset_misalignments"]:
            lines.append(_finding_line(finding))
    else:
        lines.append("  无")

    lines.append("")
    lines.append("[重复消费] (%d 组)" % len(report["duplicate_consumption"]))
    if report["duplicate_consumption"]:
        for item in report["duplicate_consumption"]:
            if item["kind"] == "exact_duplicate":
                lines.append(
                    "  - 精确重复: src=%s epoch=%s -> target %s，投递 %d 次（%s）"
                    % (item["source_offset"], item["source_epoch"],
                       _fmt_offsets(item["target_offsets"]),
                       item["delivery_count"], item["consumer_group"]))
            else:
                lines.append(
                    "  - epoch复用冲突: src=%s epochs=%s -> target %s，投递 %d 次（%s）"
                    % (item["source_offset"], item.get("source_epochs"),
                       _fmt_offsets(item["target_offsets"]),
                       item["delivery_count"], item["consumer_group"]))
    else:
        lines.append("  无")

    lines.append("")
    lines.append("[跳过记录] (%d 条)" % len(report["skipped_records"]))
    if report["skipped_records"]:
        for item in report["skipped_records"]:
            lines.append(
                "  - src=%s epoch=%s key=%s reason=%s stale_claim=%s"
                % (item["source_offset"], item["source_epoch"], item["key"],
                   item["reason"], item["stale_checkpoint_claim"]))
    else:
        lines.append("  无")

    if report["pending_records"]:
        lines.append("")
        lines.append("[待复制/滞后] (%d 条)" % len(report["pending_records"]))
        lines.append("  " + _fmt_offsets(
            [item["source_offset"] for item in report["pending_records"]]))

    cp_section = report["checkpoints"]
    lines.append("")
    lines.append("[Checkpoint] 原始 %d 条 / 去重后 %d 条 / 重复组 %d 个 / 冲突 %d 个"
                 % (cp_section["raw_count"], cp_section["deduped_count"],
                    len(cp_section["duplicate_groups"]),
                    len(cp_section["conflicts"])))
    for group in cp_section["duplicate_groups"]:
        lines.append("  - 重复键 (src=%s,tgt=%s,epoch=%s) 出现 %d 次: %s"
                     % (group["source_offset"], group["target_offset"],
                        group["source_epoch"], group["occurrences"],
                        group["ids"]))
    if cp_section["stale_ids"]:
        lines.append("  - 旧 epoch 作废: %s" % cp_section["stale_ids"])

    if report["replication"]:
        repl = report["replication"]
        lines.append("")
        lines.append("[镜像中断] state=%s at_source_offset=%s partial_batch=%s"
                     % (repl["state"], repl["at_source_offset"],
                        repl["partial_batch"]))
        if repl["reason"]:
            lines.append("  原因: %s" % repl["reason"])

    lines.append("")
    lines.append("[恢复顺序]")
    for step in report["recovery_order"]:
        flag = "必需" if step["required"] else "可选"
        lines.append("  %d. [%s|%s] %s"
                     % (step["seq"], step["code"], flag, step["title"]))
        lines.append("       %s" % step["detail"])

    lines.append(thin)
    lines.append("提示: 使用 --json 获取完整结构化报告；本工具仅分析模拟场景，"
                 "不执行真实集群变更。")
    lines.append(rule)
    return "\n".join(lines) + "\n"
