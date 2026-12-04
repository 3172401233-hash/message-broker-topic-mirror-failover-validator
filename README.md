# message-broker-topic-mirror-failover-validator

验证 topic mirror（主集群 → 备集群镜像）在主集群 leader 切换后 offset 映射
未更新所导致的** offset 错位、重复消费与记录跳过**，并计算镜像可见范围与
恢复点、输出有序恢复步骤。

> **⚠ 模拟声明（重要）**
> 本仓库中的所有 topic、集群、partition、offset、leader epoch、复制进度、
> checkpoint 与切换事件**全部是人工构造的模拟数据**（见 `examples/*.json`
> 与 `mirror_validator/scenarios.py`）。工具是纯离线分析器：**不连接任何真实
> Kafka / 消息队列集群，不执行任何真实的截断、重建或位点变更**。它只对输入
> 场景做对账并产出诊断报告与恢复预案。

## 问题背景

Topic mirror 把主集群（source）的一个 partition 顺序复制到备集群镜像 topic
（target），并维护 `source offset ( + leader epoch ) → target offset` 的映射
与周期性 checkpoint。主集群发生 leader 切换（含非干净选举、日志截断、offset
被新 epoch 复用）后，若 mirror 未感知 epoch 变化、映射未更新：

- 旧 epoch 的镜像记录仍留在 target 日志中，与新 epoch 复用同一 source offset；
- mirror 从陈旧 checkpoint 续传或至少一次重试，会把同一源记录重复追加到
  target（重复记录 → 消费者重复消费）；
- checkpoint/进度越过实际已落盘记录，或映射在截断点之后错位，会让消费者
  跳过当前源日志中缺失的记录；
- 镜像中断时部分批次落盘、进度与 target 末端不一致，恢复点必须按干净前缀
  重新对账，而不能直接相信旧 checkpoint。

本工具把上述证据作为输入，用确定性规则复现并定位这些问题。

## 快速开始

环境要求：Python 3.8.2+（仅使用标准库；已在 **Python 3.8.2** 与 Python 3.14
下运行全部测试）。

运行测试（任务指定命令，从仓库根目录执行）：

```bash
python -m unittest
```

也可以显式发现：

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
```

运行校验 CLI（不带参数时使用内置的 leader 切换模拟场景）：

```bash
python -m mirror_validator
python -m mirror_validator examples/leader_switch_stale_mapping.json
python -m mirror_validator examples/leader_switch_stale_mapping.json --json
python -m mirror_validator examples/leader_switch_stale_mapping.json \
    --json --out artifacts/mirror_validation_report.json
```

作为库调用：

```python
import json
from mirror_validator import validate_dict, render_text

with open("examples/leader_switch_stale_mapping.json", encoding="utf-8") as fh:
    scenario = json.load(fh)

report = validate_dict(scenario)
print(render_text(report))
print(report["recovery_point"])        # 恢复点
print(report["duplicate_consumption"])  # 重复消费
print(report["skipped_records"])       # 跳过记录
print(report["recovery_order"])        # 恢复顺序
```

## 输入场景格式

场景是一个 JSON 对象（也可通过 `Scenario.from_dict` 传入）。Offset 均为绝对
非负整数，日志末端为**排他**边界（`end_offset == 最后一条 offset + 1`）；
checkpoint 边界同样排他（`source_offset=10` 表示 `[0,10)` 已提交）。

| 字段 | 含义 |
| --- | --- |
| `topic` / `partition` | 模拟的 topic 与 partition |
| `simulated` | 固定为 `true`，标识全部为模拟状态 |
| `source.start_offset` / `source.end_offset` | 切换后当前源日志起止（`end` 排他，即 LEO） |
| `source.epochs[]` | 当前源日志的 leader epoch 边界 `{epoch, start_offset}` |
| `source.records[]` | 当前源记录 `{offset, epoch, key, payload}`（切换截断后的真相） |
| `target.start_offset` / `target.end_offset` | 镜像目标日志起止 |
| `target.records[]` | target 实际记录，带溯源 `{offset, origin_source_offset, origin_epoch, key, payload}` |
| `replication.state` | `running` / `caught_up` / `interrupted` / `stalled` |
| `replication.fetch_source_offset` | mirror 下一次要拉取的 source offset |
| `replication.applied_source_offset` / `applied_target_offset` | 已应用的最高位点（可选） |
| `replication.interruption` | 中断证据 `{at_source_offset, reason, partial_batch, resumable}` |
| `checkpoints[]` | checkpoint 列表 `{id, source_offset, target_offset, source_epoch, committed_at}`，允许重复 |
| `switch_events[]` | 切换事件 `{seq, type, old_epoch, new_epoch, switch_offset, truncate_to, mirror_detected, note}` |
| `consumer.group` / `consumer.start_target_offset` | 消费镜像的消费者组及其读取起点（target offset） |

`examples/` 下提供四个可直接运行的场景：

| 文件 | 覆盖主题 | 期望状态 |
| --- | --- | --- |
| `examples/healthy_mirror.json` | 健康镜像、checkpoint 与映射一致 | `healthy` |
| `examples/leader_switch_stale_mapping.json` | **leader 切换**、epoch 复用、旧 epoch 记录、重复记录、错位 | `recovery_required` |
| `examples/partial_replication.json` | **部分复制**、镜像中断、部分批次落盘、滞后尾段 | `degraded` |
| `examples/duplicate_checkpoint.json` | **重复 checkpoint** 去重与幂等恢复点 | `degraded` |

## 分析规则

引擎 `mirror_validator/engine.py` 按以下确定性规则计算，全部结果可在报告 JSON
中追溯到具体 offset 与 finding 编码。

1. **Epoch 围栏**：由 `source.epochs` 解析任意 offset 所属当前 epoch；切换事件
   的 `truncate_to`（缺省取 `switch_offset`）定义截断点。若切换事件
   `mirror_detected=false`，直接产生 critical 根因 finding
   `leader_switch_mapping_stale`。
2. **Target 记录分类**：逐条把 target 记录的溯源 `(origin_source_offset,
   origin_epoch)` 与当前源日志对账：
   - 源 offset 不存在 → `orphan_source_record`；
   - epoch 不一致 → `stale_epoch_record`（旧 epoch / offset 复用）；
   - 溯源身份在 target 中出现多次 → `duplicate_mapping`（重复记录）。
3. **最长干净前缀（可见范围与恢复点核心）**：按 target offset 顺序行走，要求
   target offset 连续、溯源记录存在且 epoch 匹配、身份不重复、`origin_source_offset`
   从 `source.start_offset` 起严格连续递增。遇到第一个异常即停止，得到
   `clean_prefix: target [start, clean_target_end) <-> source [start,
   clean_source_end)` 与停止原因。这就是消费者可安全依赖的**一致可见范围**；
   物理可见范围另计 `target_physical [start, end)`。
4. **源覆盖与跳过/待复制**：对每条当前源记录统计有效 target 副本数
   （`mirrored` / `duplicated` / `missing`）。缺失记录若落在 checkpoint 声明
   边界或已拉取位置之内 → `skipped_records`（其中被陈旧 epoch checkpoint 声明
   的标记 `reason=claimed_by_stale_epoch_checkpoint`）；否则归入
   `pending_records`（正常滞后 / 中断未拉取），避免把部分复制的尾段误判为跳过。
5. **重复消费模拟**：按消费者读取窗口 `[consumer.start_target_offset,
   target.end)` 重放投递：
   - 同一 `(source_offset, source_epoch)` 出现多次 → `exact_duplicate`
     （at-least-once / 未截断重复后缀）；
   - 同一 `source_offset` 跨多个 epoch → `epoch_reuse_collision`
     （旧 offset-only 映射无法区分两代记录）。
6. **Checkpoint 处理**：按 `(source_offset, target_offset, source_epoch)`
   去重，完全相同的重复行只计一次并产生 `duplicate_checkpoint` 警告；同一
   `source_offset` 出现不同映射 → `checkpoint_conflict`；checkpoint 跨越切换
   截断点且 epoch 更旧 → `checkpoint_epoch_stale` 作废；`target_offset`/
   `source_offset` 超过日志末端 → 越界 finding；边界前一条 target 记录与
   checkpoint 边界 `(source_offset-1, target_offset-1, epoch)` 不符 →
   `checkpoint_boundary_drift`（offset 错位的直接证据）。
7. **镜像中断**：`replication.state=interrupted/stalled` 或存在
   `interruption` 块时产生 `mirror_interrupted` 警告，并把中断点、部分批次
   标志与恢复点关联；已落盘的部分批次只要位于干净前缀内就会被保留，恢复点
   从其后一个 offset 继续。
8. **恢复点**：默认取干净前缀末端 `(source_offset=clean_source_end,
   target_offset=clean_target_end, source_epoch=当前 epoch)`，依据
   `clean_prefix_reconciliation`；若存在未失效、未越界且与干净前缀完全一致
   的最新 checkpoint，则采用该 checkpoint，依据 `consistent_checkpoint`。
   `recovery_point.truncate_target_to` 即恢复前应把镜像日志截断到的 target
   offset。
9. **状态聚合**：有 critical/error finding → `recovery_required`；仅有 warning
   → `degraded`；否则 `healthy`。

## 输出报告

`validate_dict` / `validate_scenario` 返回的 dict 包含：

- `status` 与 `summary`（各类计数与严重度）；
- `visible_range`：物理范围、消费者窗口、干净前缀、有效/旧 epoch/重复
  target offset、源覆盖跨度、复制滞后；
- `recovery_point`：恢复位点、epoch、依据、建议截断点、可用 checkpoint；
- `checkpoints`：原始/去重计数、重复组、冲突、作废 id、安全 checkpoint；
- `mapping.target_records` 与 `mapping.source_coverage`：逐条对账明细；
- `offset_misalignments`：全部 `offset_misalignment` 类 finding
  （错位、旧 epoch、孤儿、重复映射、边界漂移、未检测切换）；
- `duplicate_consumption`：消费者窗口内的重复消费组；
- `skipped_records` / `pending_records`：跳过与待复制明细；
- `replication`：中断评估；
- `recovery_order`：带 `seq/code/title/detail/required/offsets` 的有序恢复
  步骤；
- `findings`：完整 finding 列表（`code/severity/category/message/details`）。

典型 leader 切换场景的关键结论：干净前缀 `target/source [0,8)`，恢复点
`(source=8, target=8, epoch=1)`，截断 target 到 8 并移除 `[8,14)` 共 6 条
异常记录；target 8/9/10 为旧 epoch 记录；`(src=8,epoch=1)` 在 target
`[11,13]` 精确重复；src 8/9 发生 epoch 复用冲突；当前源 src 10/11 缺失 →
跳过。完整示例报告见 `artifacts/mirror_validation_report.json`。

## 恢复顺序（runbook）

报告 `recovery_order` 按以下固定顺序生成，`required=false` 的步骤表示该场景
无需执行（例如无异常后缀时不截断）：

1. `stop_mirror_writes` — 暂停 mirror 写入与受影响消费者；
2. `confirm_leader_epoch` — 确认切换事件与当前 leader epoch、截断边界；
3. `deduplicate_checkpoints` — 去重并校验 checkpoint；
4. `invalidate_stale_checkpoints` — 作废跨截断点的旧 epoch checkpoint；
5. `reconcile_offset_mapping` — 用 target 溯源元数据对账映射；
6. `truncate_target_suffix` — 截断镜像目标日志异常后缀（含具体 offset 列表）；
7. `rebuild_offset_mapping` — 重建带 `(source_offset, source_epoch)` 键的映射；
8. `resume_replication` — 从恢复点续传并补齐缺失范围；
9. `verify_and_resume_consumers` — 复跑校验清零后恢复消费者。

健康场景只输出 `resume_replication`（从一致 checkpoint 继续）与
`verify_and_resume_consumers` 两步。

## 目录结构

```text
mirror_validator/
  __init__.py        # 公共 API
  model.py           # 场景数据模型与 JSON 解析/校验
  engine.py          # 对账、可见范围/恢复点、错位/重复/跳过、恢复顺序
  render.py          # 中文文本报告与 JSON 序列化
  scenarios.py       # 内置模拟场景（CLI demo 与测试共用）
  __main__.py        # python -m mirror_validator CLI
examples/             # 四个模拟场景 JSON 输入
tests/               # unittest 套件（43 个测试）
artifacts/           # 生成的示例报告等产物
README.md
```

## 测试覆盖

`python -m unittest` 共 43 个测试，全部通过（Python 3.8.2 与 3.14）。
任务要求的三个主题对应：

- **leader 切换**：`tests/test_leader_switch.py`
  （`LeaderSwitchTests`，11 个用例）覆盖 epoch 0→1、截断到 8、offset 复用、
  未检测切换、旧 epoch 记录、边界漂移、陈旧 checkpoint 作废、精确重复、
  epoch 复用冲突、跳过记录、恢复点与恢复顺序、消费者窗口作用域。
- **部分复制**：`tests/test_partial_replication.py`
  （`PartialReplicationTests`，6 个用例）覆盖中断标志、部分批次落盘保留、
  物理可见范围、恢复点 `(7,7,epoch=2)`、尾段记为 pending 而非 skipped、
  无需截断，以及 checkpoint 超前于 target 时产生 `[7,8]` 跳过。
- **重复 checkpoint**：`tests/test_duplicate_checkpoint.py`
  （`DuplicateCheckpointTests`，4 个用例）覆盖三条相同 checkpoint 去重为
  一组（occurrences=3）、重复不推进恢复点、五条重放幂等、重复 checkpoint
  与重复 target 记录共存时的截断恢复顺序。

另有 `tests/test_healthy_mirror.py`（健康基线）、
`tests/test_cli_and_examples.py`（四个示例状态、CLI `--json/--out`、
子进程 `python -m mirror_validator`）、`tests/test_model_validation.py`
（非法输入防护）与 `tests/test_edge_cases.py`（checkpoint 冲突、孤儿源记录、
被正确检测的干净切换）。

## 设计约束与边界

- 纯 Python 标准库实现，兼容 Python 3.8.2 语法与行为；无第三方依赖。
- 所有结论只基于输入快照；工具不连接集群、不修改任何真实状态。
- 模型针对单 partition 的 Kafka 风格 offset/epoch 语义；多 partition 可按
  partition 分别构造场景多次调用。
- 若输入缺少 epoch 信息，引擎按 offset 匹配并在报告中保留 `origin_epoch`
  为空的明细；生产使用时应补齐 leader epoch 以获得严格的代际围栏。
