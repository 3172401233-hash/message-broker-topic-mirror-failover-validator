# -*- coding: utf-8 -*-
"""Input model and parsing for the simulated topic-mirror validator.

The scenario document describes a single topic partition observed at one
point in time after (or during) a primary-cluster leader switch. Every value
is simulated; the parser never opens a network connection.

Offset convention
-----------------
All offsets are absolute, non-negative integers and log ends are exclusive
(``end_offset == last_offset + 1``), matching Kafka's log-end-offset
convention. Checkpoint boundaries are also exclusive: a checkpoint
``source_offset=10`` claims that source offsets ``[0, 10)`` are committed.
"""

import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


class ScenarioError(ValueError):
    """Raised when a scenario document is malformed or internally invalid."""


def _as_int(value: Any, name: str, default: Optional[int] = None,
            required: bool = False) -> Optional[int]:
    if value is None:
        if required:
            raise ScenarioError("missing required integer field: %s" % name)
        return default
    if isinstance(value, bool):
        raise ScenarioError("field %s must be an integer, got bool" % name)
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text.lstrip("-").isdigit():
            return int(text)
    raise ScenarioError("field %s must be an integer, got %r" % (name, value))


def _as_str(value: Any, default: str = "") -> str:
    if value is None:
        return default
    return str(value)


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on", "simulated")
    return bool(value)


def _as_dict(value: Any, name: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise ScenarioError("field %s must be an object" % name)
    return value


@dataclass
class EpochRange:
    """A leader-epoch boundary in the current source log."""

    epoch: int
    start_offset: int


@dataclass
class SourceRecord:
    """One record in the current source (primary) partition log."""

    offset: int
    epoch: Optional[int]
    key: str
    payload: str


@dataclass
class TargetRecord:
    """One record actually appended to the mirror (standby) partition log."""

    offset: int
    origin_source_offset: int
    origin_epoch: Optional[int]
    key: str
    payload: str


@dataclass
class Checkpoint:
    """A mirror committed offset mapping boundary."""

    id: str
    source_offset: int
    target_offset: int
    source_epoch: Optional[int]
    committed_at: str
    raw_index: int


@dataclass
class SwitchEvent:
    """A recorded leader switch / failover event on the source cluster."""

    seq: int
    type: str
    at: str
    old_epoch: Optional[int]
    new_epoch: Optional[int]
    switch_offset: Optional[int]
    truncate_to: Optional[int]
    mirror_detected: bool
    note: str


@dataclass
class Interruption:
    """Evidence of a mirror replication interruption."""

    at_source_offset: Optional[int]
    reason: str
    partial_batch: bool
    resumable: bool


@dataclass
class ReplicationProgress:
    """Mirror replication progress counters."""

    state: str
    fetch_source_offset: Optional[int]
    applied_source_offset: Optional[int]
    applied_target_offset: Optional[int]
    interruption: Optional[Interruption]


@dataclass
class ConsumerSpec:
    """A consumer group reading the mirror topic."""

    group: str
    start_target_offset: int


@dataclass
class Scenario:
    """Normalized scenario consumed by the validation engine."""

    topic: str
    partition: int
    simulated: bool
    source_start: int
    source_end: int
    epochs: List[EpochRange]
    source_records: List[SourceRecord]
    target_start: int
    target_end: int
    target_records: List[TargetRecord]
    replication: ReplicationProgress
    checkpoints: List[Checkpoint]
    switch_events: List[SwitchEvent]
    consumer: ConsumerSpec
    raw: Dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "Scenario":
        if not isinstance(data, dict):
            raise ScenarioError("scenario must be a JSON object")

        source = _as_dict(data.get("source", {}), "source")
        target = _as_dict(data.get("target", {}), "target")
        replication = _as_dict(data.get("replication", {}), "replication")
        consumer_data = _as_dict(data.get("consumer", {}), "consumer")

        source_start = _as_int(source.get("start_offset"), "source.start_offset", 0)
        source_end = _as_int(source.get("end_offset"), "source.end_offset",
                             required=True)
        target_start = _as_int(target.get("start_offset"), "target.start_offset", 0)
        target_end = _as_int(target.get("end_offset"), "target.end_offset",
                             required=True)
        if source_start < 0 or source_end < source_start:
            raise ScenarioError("source offsets must satisfy 0 <= start <= end")
        if target_start < 0 or target_end < target_start:
            raise ScenarioError("target offsets must satisfy 0 <= start <= end")

        epochs = []  # type: List[EpochRange]
        for index, item in enumerate(source.get("epochs", []) or []):
            item = _as_dict(item, "source.epochs[%d]" % index)
            epoch = _as_int(item.get("epoch"), "epoch", required=True)
            start_offset = _as_int(item.get("start_offset"), "start_offset",
                                   required=True)
            if epoch < 0 or start_offset < 0:
                raise ScenarioError("epoch boundaries must be non-negative")
            epochs.append(EpochRange(epoch=epoch, start_offset=start_offset))

        source_records = []  # type: List[SourceRecord]
        seen_source_offsets = set()
        for index, item in enumerate(source.get("records", []) or []):
            item = _as_dict(item, "source.records[%d]" % index)
            offset = _as_int(item.get("offset"), "source record offset",
                             required=True)
            if offset < 0:
                raise ScenarioError("source record offset must be non-negative")
            if offset in seen_source_offsets:
                raise ScenarioError("duplicate source record offset: %s" % offset)
            seen_source_offsets.add(offset)
            epoch = _as_int(item.get("epoch"), "source record epoch")
            source_records.append(SourceRecord(
                offset=offset,
                epoch=epoch,
                key=_as_str(item.get("key"), ""),
                payload=_as_str(item.get("payload", item.get("value")), ""),
            ))

        target_records = []  # type: List[TargetRecord]
        seen_target_offsets = set()
        for index, item in enumerate(target.get("records", []) or []):
            item = _as_dict(item, "target.records[%d]" % index)
            offset = _as_int(item.get("offset"), "target record offset",
                             required=True)
            origin_source_offset = _as_int(
                item.get("origin_source_offset", item.get("source_offset")),
                "target.origin_source_offset", required=True)
            if offset < 0:
                raise ScenarioError("target record offset must be non-negative")
            if offset in seen_target_offsets:
                raise ScenarioError("duplicate target log offset: %s" % offset)
            seen_target_offsets.add(offset)
            origin_epoch = _as_int(
                item.get("origin_epoch", item.get("source_epoch")),
                "target.origin_epoch")
            target_records.append(TargetRecord(
                offset=offset,
                origin_source_offset=origin_source_offset,
                origin_epoch=origin_epoch,
                key=_as_str(item.get("key"), ""),
                payload=_as_str(item.get("payload", item.get("value")), ""),
            ))

        interruption = None
        interruption_data = replication.get("interruption")
        if isinstance(interruption_data, dict):
            interruption = Interruption(
                at_source_offset=_as_int(
                    interruption_data.get("at_source_offset"),
                    "interruption.at_source_offset"),
                reason=_as_str(interruption_data.get("reason"), ""),
                partial_batch=_as_bool(interruption_data.get("partial_batch"), False),
                resumable=_as_bool(interruption_data.get("resumable"), True),
            )

        progress = ReplicationProgress(
            state=_as_str(replication.get("state"), "unknown"),
            fetch_source_offset=_as_int(
                replication.get("fetch_source_offset"),
                "replication.fetch_source_offset"),
            applied_source_offset=_as_int(
                replication.get("applied_source_offset"),
                "replication.applied_source_offset"),
            applied_target_offset=_as_int(
                replication.get("applied_target_offset"),
                "replication.applied_target_offset"),
            interruption=interruption,
        )

        checkpoints = []  # type: List[Checkpoint]
        for index, item in enumerate(data.get("checkpoints", []) or []):
            item = _as_dict(item, "checkpoints[%d]" % index)
            source_offset = _as_int(item.get("source_offset"),
                                     "checkpoint.source_offset", required=True)
            target_offset = _as_int(item.get("target_offset"),
                                     "checkpoint.target_offset", required=True)
            checkpoints.append(Checkpoint(
                id=_as_str(item.get("id"), "cp-%d" % (index + 1)),
                source_offset=source_offset,
                target_offset=target_offset,
                source_epoch=_as_int(item.get("source_epoch"),
                                     "checkpoint.source_epoch"),
                committed_at=_as_str(item.get("committed_at"), ""),
                raw_index=index,
            ))

        switch_events = []  # type: List[SwitchEvent]
        for index, item in enumerate(data.get("switch_events", []) or []):
            item = _as_dict(item, "switch_events[%d]" % index)
            switch_events.append(SwitchEvent(
                seq=_as_int(item.get("seq"), "switch seq", default=index + 1),
                type=_as_str(item.get("type"), "leader_switch"),
                at=_as_str(item.get("at"), ""),
                old_epoch=_as_int(item.get("old_epoch"), "switch.old_epoch"),
                new_epoch=_as_int(item.get("new_epoch"), "switch.new_epoch"),
                switch_offset=_as_int(item.get("switch_offset"),
                                      "switch.switch_offset"),
                truncate_to=_as_int(item.get("truncate_to"),
                                    "switch.truncate_to"),
                mirror_detected=_as_bool(item.get("mirror_detected"), False),
                note=_as_str(item.get("note"), ""),
            ))

        consumer_start = _as_int(
            consumer_data.get("start_target_offset"),
            "consumer.start_target_offset", default=target_start,
        )
        consumer = ConsumerSpec(
            group=_as_str(consumer_data.get("group"), "mirror-readers"),
            start_target_offset=consumer_start,
        )

        return cls(
            topic=_as_str(data.get("topic"), "simulated-topic"),
            partition=_as_int(data.get("partition"), "partition", default=0) or 0,
            simulated=_as_bool(data.get("simulated"), True),
            source_start=source_start,
            source_end=source_end,
            epochs=epochs,
            source_records=source_records,
            target_start=target_start,
            target_end=target_end,
            target_records=target_records,
            replication=progress,
            checkpoints=checkpoints,
            switch_events=switch_events,
            consumer=consumer,
            raw=data,
        )


def load_scenario_file(path: str) -> Dict[str, Any]:
    """Load and parse a scenario JSON file into a raw dict."""
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    return data
