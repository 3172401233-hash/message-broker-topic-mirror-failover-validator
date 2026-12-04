# -*- coding: utf-8 -*-
"""Built-in SIMULATED scenarios.

These dicts are the canonical inputs for the CLI demo, the JSON files under
``examples/`` and the unit tests. Every cluster/topic/offset/event is fake.
"""

from typing import Dict, Any


def _source_record(offset, epoch, prefix="order", payload_prefix="payload"):
    return {
        "offset": offset,
        "epoch": epoch,
        "key": "%s-%d" % (prefix, offset),
        "payload": "%s-%s-%d" % (payload_prefix, prefix, offset),
    }


def _target_record(offset, origin_source_offset, origin_epoch,
                    key=None, payload=None):
    return {
        "offset": offset,
        "origin_source_offset": origin_source_offset,
        "origin_epoch": origin_epoch,
        "key": key if key is not None else "order-%d" % origin_source_offset,
        "payload": payload
        if payload is not None
        else "payload-order-%d" % origin_source_offset,
    }


def healthy_scenario():
    """A fully consistent mirror caught up with its checkpoint."""
    return {
        "schema_version": "1.0",
        "simulated": True,
        "topic": "orders",
        "partition": 0,
        "consumer": {"group": "mirror-readers", "start_target_offset": 0},
        "source": {
            "start_offset": 0,
            "end_offset": 10,
            "epochs": [{"epoch": 0, "start_offset": 0}],
            "records": [_source_record(i, 0) for i in range(10)],
        },
        "target": {
            "start_offset": 0,
            "end_offset": 10,
            "records": [_target_record(i, i, 0) for i in range(10)],
        },
        "replication": {
            "state": "caught_up",
            "fetch_source_offset": 10,
            "applied_source_offset": 9,
            "applied_target_offset": 9,
        },
        "checkpoints": [
            {
                "id": "cp-healthy-1",
                "source_offset": 10,
                "target_offset": 10,
                "source_epoch": 0,
                "committed_at": "2026-12-05T01:00:00+08:00",
            }
        ],
        "switch_events": [],
    }


def leader_switch_scenario():
    """Primary leader switch with truncation + stale unmapped mirror state.

    Story (all simulated):

    1. Epoch 0 mirrors source offsets 0..10 to target offsets 0..10;
       checkpoint cp-001 marks boundary (source=11, target=11, epoch=0) and
       the same checkpoint row is delivered twice (duplicate checkpoint).
    2. Primary failover elects a divergent leader: epoch 1 starts at offset 8
       and the log is truncated to 8. Old epoch-0 records at source offsets
       8..10 are lost; offsets 8/9 are reused by new epoch-1 records and
       offsets 10/11 are fresh epoch-1 writes (current source end = 12).
    3. The mirror never detects the switch. Its target log still holds the
       old epoch-0 copies at target 8..10, then appends epoch-1 copies at
       target 11 (src 8), 12 (src 9) and a retried duplicate of src 8 at
       target 13. A stale checkpoint cp-002 claims (source=12,target=14,
       epoch=0).

    Expected diagnosis: clean prefix target/source [0,8); recovery point
    (8,8,epoch=1); stale records at target 8/9/10; exact duplicate
    (src=8,epoch=1) at target 11/13; epoch-reuse collisions for src 8 and 9;
    skipped current records src 10/11.
    """
    source_records = [_source_record(i, 0, payload_prefix="old") for i in range(8)]
    source_records += [
        _source_record(8, 1, payload_prefix="new"),
        _source_record(9, 1, payload_prefix="new"),
        _source_record(10, 1, payload_prefix="new"),
        _source_record(11, 1, payload_prefix="new"),
    ]
    target_records = [_target_record(i, i, 0, payload="old-payload-order-%d" % i)
                      for i in range(8)]
    target_records += [
        _target_record(8, 8, 0, payload="old-payload-order-8"),
        _target_record(9, 9, 0, payload="old-payload-order-9"),
        _target_record(10, 10, 0, payload="old-payload-order-10"),
        _target_record(11, 8, 1, payload="new-payload-order-8"),
        _target_record(12, 9, 1, payload="new-payload-order-9"),
        _target_record(13, 8, 1, payload="new-payload-order-8"),
    ]
    return {
        "schema_version": "1.0",
        "simulated": True,
        "topic": "orders",
        "partition": 0,
        "consumer": {"group": "mirror-readers-replay", "start_target_offset": 0},
        "source": {
            "start_offset": 0,
            "end_offset": 12,
            "epochs": [
                {"epoch": 0, "start_offset": 0},
                {"epoch": 1, "start_offset": 8},
            ],
            "records": source_records,
        },
        "target": {
            "start_offset": 0,
            "end_offset": 14,
            "records": target_records,
        },
        "replication": {
            "state": "running",
            "fetch_source_offset": 12,
        },
        "checkpoints": [
            {
                "id": "cp-001",
                "source_offset": 11,
                "target_offset": 11,
                "source_epoch": 0,
                "committed_at": "2026-12-05T01:00:00+08:00",
            },
            {
                "id": "cp-001-copy",
                "source_offset": 11,
                "target_offset": 11,
                "source_epoch": 0,
                "committed_at": "2026-12-05T01:01:00+08:00",
            },
            {
                "id": "cp-002-stale",
                "source_offset": 12,
                "target_offset": 14,
                "source_epoch": 0,
                "committed_at": "2026-12-05T01:10:00+08:00",
            },
        ],
        "switch_events": [
            {
                "seq": 1,
                "type": "leader_switch",
                "at": "2026-12-05T01:05:00+08:00",
                "old_epoch": 0,
                "new_epoch": 1,
                "switch_offset": 8,
                "truncate_to": 8,
                "mirror_detected": False,
                "note": "模拟非干净选举：新 leader 日志截断到 offset 8，"
                        "旧 epoch 的 8..10 记录丢失，offset 8/9 被新 epoch "
                        "记录复用；mirror 未更新 offset 映射",
            }
        ],
    }


def partial_replication_scenario():
    """Mirror interrupted mid-batch: 7 of 10 source records applied."""
    return {
        "schema_version": "1.0",
        "simulated": True,
        "topic": "payments",
        "partition": 3,
        "consumer": {"group": "payment-mirror-readers", "start_target_offset": 0},
        "source": {
            "start_offset": 0,
            "end_offset": 10,
            "epochs": [{"epoch": 2, "start_offset": 0}],
            "records": [_source_record(i, 2, prefix="pay") for i in range(10)],
        },
        "target": {
            "start_offset": 0,
            "end_offset": 7,
            "records": [_target_record(i, i, 2, key="pay-%d" % i,
                                       payload="payload-pay-%d" % i)
                        for i in range(7)],
        },
        "replication": {
            "state": "interrupted",
            "fetch_source_offset": 7,
            "applied_source_offset": 6,
            "applied_target_offset": 6,
            "interruption": {
                "at_source_offset": 7,
                "reason": "模拟批量拉取过程中连接重置；批次起点 7 尚未追加，"
                          "src6 属于上一批并已落盘",
                "partial_batch": True,
                "resumable": True,
            },
        },
        "checkpoints": [
            {
                "id": "cp-partial-1",
                "source_offset": 7,
                "target_offset": 7,
                "source_epoch": 2,
                "committed_at": "2026-12-05T02:00:00+08:00",
            }
        ],
        "switch_events": [],
    }


def duplicate_checkpoint_scenario():
    """Healthy mirror with the same checkpoint replayed/committed three times."""
    return {
        "schema_version": "1.0",
        "simulated": True,
        "topic": "inventory",
        "partition": 1,
        "consumer": {"group": "inventory-readers", "start_target_offset": 0},
        "source": {
            "start_offset": 0,
            "end_offset": 6,
            "epochs": [{"epoch": 0, "start_offset": 0}],
            "records": [_source_record(i, 0, prefix="inv") for i in range(6)],
        },
        "target": {
            "start_offset": 0,
            "end_offset": 6,
            "records": [_target_record(i, i, 0, key="inv-%d" % i,
                                       payload="payload-inv-%d" % i)
                        for i in range(6)],
        },
        "replication": {
            "state": "caught_up",
            "fetch_source_offset": 6,
            "applied_source_offset": 5,
            "applied_target_offset": 5,
        },
        "checkpoints": [
            {
                "id": "cp-inv-early",
                "source_offset": 4,
                "target_offset": 4,
                "source_epoch": 0,
                "committed_at": "2026-12-05T03:00:00+08:00",
            },
            {
                "id": "cp-inv-dup-a",
                "source_offset": 6,
                "target_offset": 6,
                "source_epoch": 0,
                "committed_at": "2026-12-05T03:05:00+08:00",
            },
            {
                "id": "cp-inv-dup-b",
                "source_offset": 6,
                "target_offset": 6,
                "source_epoch": 0,
                "committed_at": "2026-12-05T03:07:00+08:00",
            },
            {
                "id": "cp-inv-dup-c",
                "source_offset": 6,
                "target_offset": 6,
                "source_epoch": 0,
                "committed_at": "2026-12-05T03:09:00+08:00",
            },
        ],
        "switch_events": [],
    }


SCENARIO_BUILDERS = {
    "healthy_mirror.json": healthy_scenario,
    "leader_switch_stale_mapping.json": leader_switch_scenario,
    "partial_replication.json": partial_replication_scenario,
    "duplicate_checkpoint.json": duplicate_checkpoint_scenario,
}


def demo_scenario() -> Dict[str, Any]:
    """Default scenario used by ``python -m mirror_validator``."""
    return leader_switch_scenario()
