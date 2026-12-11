# Elasticsearch 主分片提升验证器（primary-shard-promotion-validator）

面向“主分片失效瞬间，master 选举、延迟副本提升、shard relocation 与
mapping 更新并发”的事故场景，提供一个**纯 Python 标准库、确定性、可离线
运行**的协议参考实现与独立校验器。它在进程内建模节点、分片副本、translog、
集群状态代次、primary term / fence token、幂等外部操作、mapping/alias/
ingest pipeline 绑定、分配任务、搜索请求与资源账本，并用固定故障战役验证
题面的全部安全不变量与 SLO。它不连接真实 Elasticsearch，也不发送网络请求。

## 一分钟运行

```bash
# 编译 + 33 个 unittest + 全量验收（4 个种子战役、12 个交错矩阵、朴素对照、
# SLO 门禁、五类资源上限），并写出 artifacts 报告
./run_checks.sh

# 只跑测试
python3 -m unittest discover -s tests -v

# 完整验收（写 artifacts/primary-shard-promotion-report.json、result.json、
# campaign-trace.jsonl）
python3 validate.py

# 快速验收（1 个战役 + 2 个矩阵种子，仍含完整性能/上限门禁）
python3 validate.py --quick

# 作为包模块运行 / 安装后的控制台命令
python3 -m shard_promotion_validator --quick --no-write-report
primary-shard-promotion-validator --quick
```

本机 Python 3.14、仅标准库环境下 `./run_checks.sh` 稳定通过：33 个测试全部
OK（`unittest` 与 `pytest` 均可收集）；4 个硬化战役与 12 个交错种子全部
`PASS`；最大故障恢复虚拟时间 `1278 ms`（门槛 `5000 ms`，矩阵最大 `1229 ms`）。
SLO 门禁使用种子固定的确定性服务时延模型（LCG + 按真实控制面计时校准的协议
开销）：吞吐保持率 `0.968`（门槛 `>= 0.75`），搜索 P99 开销比 `1.028`
（门槛 `<= 1.20`）。另有真实配对微基准（写服务步长 `10000 us`、搜
`2500 us`）作为证据，参考运行实测吞吐比约 `0.982`、P99 比约 `1.051`；
为避免共享机器调度噪声翻转门禁，验收判定采用确定性模型。五类内存上限全部
硬生效；朴素引擎完整复现 9 类题面故障码。所有性能数字均为离线模型，生产
部署应替换为真实磁盘/网络故障注入基准。

## 题面风险与强制规则映射

| 题面中的故障 | 参考协议的强制机制 | 关键拒绝码 / 校验结论 |
| --- | --- | --- |
| 旧 primary 恢复后继续写、refresh | 每次主任期有单调 `primary_term` 与不透明 `fence_token`；写/refresh 必须匹配节点已安装租约；恢复先执行 rejoin 握手应用最新状态再降级 | `PRIMARY_FENCED`、`STALE_PRIMARY_TERM`、`STALE_REFRESH_FENCED`；审计 `STALE_PRIMARY_WRITE_ACCEPTED=0` |
| 旧 relocation target 仍可写/refresh/分配 | relocation 属于特定集群状态代次；新 bundle 原子取消旧 relocation，目标副本置 `FENCED`；分配任务按状态版本与代次失效 | `RELOCATION_TARGET_FENCED`、`STALE_ALLOCATION_TASK`；`STALE_RELOCATION_TARGET_ACTION=0` |
| 延迟集群状态让同一 shard 在两节点同时可写 | 集群状态版本单调、不可变快照；节点只按序应用；切代点由 master 在同一原子状态中安装新 primary 与 fence | 每个路由代次恰有一个 `primary_node`；时间线切代后旧节点的成功写为 0 |
| 新 primary 从不同 translog 提交、重试产生两个版本 | 写携带全局 `op_id`，translog 按 `op_id` 去重与调和；提升前过 acknowledged 前缀同步屏障；重试返回原回执 | 同一 `op_id` 只有一个版本 token；`EXT-1002` 朴素对照出现 `t1-s12-v2` 与 `t2-s12-v2` 被 `EXTERNAL_OP_VERSION_DIVERGENCE` 捕获 |
| 已确认文档丢失 | 硬化写在主 translog 持久化并同步到 ISR 副本后才回执；恢复时按 `op_id` 合并旧主已确认前缀，未确认尾部分离隔离 | `ACKED_DOCUMENT_LOST=0`；聚焦测试验证旧主独有 acked op 被合并 |
| ingest pipeline / alias rollover / mapping 分别命中新旧状态 | mapping、pipeline、alias 与路由提升在**同一个** `ClusterStateSnapshot` 原子发布；请求固定一个快照，三元组来自同一版本 | `MIXED_STATE_BINDING=0`；v3 bundle 同时含 map-v2/pipe-v2/alias-gen-2/term2 |
| 搜索分别命中新旧 shard、副本追平后结果跳变 | 搜索只服务当前 primary 或已追平副本；未追平/围栏副本返回 `REPLICA_NOT_CAUGHT_UP`/`STALE_SEARCH_TARGET`，客户端改走当前主；结果带版本 token | 收敛后 `doc:doc-43` 所有服务结果均为 `t1-s12-v2`；朴素轮询出现 3 种 token 被 `SEARCH_RESULT_OSCILLATION` 捕获 |
| master 选举与提升/relocation/mapping 并发 | 确定性事件脚本 + 种子化时序抖动矩阵（选举、屏障、投递、恢复时长），全部在 5 s 预算内 | 12 矩阵种子最大恢复 `1229 ms` |
| 吞吐低于基线 75%、P99 增加超过 20% | 确定性 SLO 模型（LCG 服务时延 + 按真实控制面校准的协议开销）做门禁；真实朴素/硬化配对微基准留证 | 门禁 `throughput_ratio=0.968 >= 0.75`、`p99_ratio=1.028 <= 1.20`；真实微基准参考值约 `0.982/1.051` |
| shard/translog/待分配任务/搜索请求/集群状态内存无上限 | `BoundedMap`/`BoundedQueue`/`Translog` 同时约束条目数与近似字节数，默认 fail-closed；搜索在途槽位与分配队列满时背压拒绝 | `resource_caps_passed=true`，验收逐项触发 `CapacityExceeded`/`SEARCH_BUDGET_EXCEEDED`/`ALLOCATION_QUEUE_FULL` |
| 故障影响未受影响索引 | `metrics/0` 主副本放在不承载故障分片的 `node-c`，全程持续读写；校验按索引隔离 | `unaffected_index_stable=true`，20+ 条 metrics 写全部在权威主持久化且无违规 |

## 目录结构

| 路径 | 职责 |
| --- | --- |
| `shard_promotion_validator/model.py` | 枚举、节点/分片/路由/集群状态快照、mapping/pipeline/alias、translog 条目、请求/回执/搜索结果、Finding、CampaignResult |
| `shard_promotion_validator/bounded.py` | `BoundedMap`、`BoundedQueue`、`CapacityExceeded`、`ResourceLimits` 五类资源硬上限 |
| `shard_promotion_validator/translog.py` | 有界 translog（滚动/增量字节与视图）、按 `op_id` 的跨代次调和 `reconcile_logs`、文档视图折叠 |
| `shard_promotion_validator/engine.py` | **硬化参考协议** `FencedPromotionEngine`：状态原子发布/应用、选举、租约与 fence、提升屏障、bundle、relocation 取消、写入/refresh/搜索门禁、副本同步与恢复调和 |
| `shard_promotion_validator/legacy.py` | **朴素对照引擎** `LegacyPromotionEngine`：无围栏、无屏障、控制面独立延迟投递，确定性复现事故 |
| `shard_promotion_validator/scenario.py` | 固定故障战役脚本、种子时序矩阵、双平面驱动与证据收集 |
| `shard_promotion_validator/validator.py` | 独立不变量审计器（9 组检查、违规码、报告） |
| `shard_promotion_validator/performance.py` | SLO 阈值（5000 ms / 0.75 / 1.20）、百分位、配对性能基准 |
| `shard_promotion_validator/acceptance.py` | 门禁聚合、资源上限验证、JSON/JSONL 报告与 CLI |
| `tests/` | 33 个 unittest：有界资源、围栏协议、调和、战役不变量、朴素复现、性能与 CLI 子进程 |
| `docs/design.md` | 中文设计文档：根因、不变量、协议时序、拒绝码与验收映射 |
| `artifacts/` | 验收报告 `primary-shard-promotion-report.json`、门禁结果 `result.json`、主战役轨迹 `campaign-trace.jsonl` |

## 快速 API

```python
from shard_promotion_validator import (
    run_hardened_campaign, run_legacy_campaign, run_interleaving_matrix,
    audit_result, FencedPromotionEngine, WriteRequest, SearchRequest,
    ResourceLimits, benchmark_slo,
)
from shard_promotion_validator.performance import deterministic_slo_model

safe = run_hardened_campaign(seed=7)
assert safe.passed, safe.violations
print(safe.metrics["recovery_ms"])      # 约 916 ms（种子 7）

legacy = run_legacy_campaign(seed=7)
assert {"EXTERNAL_OP_VERSION_DIVERGENCE", "SEARCH_RESULT_OSCILLATION",
        "MIXED_STATE_BINDING"} <= set(legacy.codes())

matrix = run_interleaving_matrix(count=12)
assert matrix["passed"] and matrix["max_recovery_ms"] <= 5000

slo = deterministic_slo_model()
assert slo["throughput_ratio"] >= 0.75 and slo["p99_overhead_ratio"] <= 1.20
real_control_benchmark = benchmark_slo()  # 真实控制面计时，仅作证据
assert real_control_benchmark.safe_control_ops_s > 0
```

也可以直接驱动引擎做自定义实验：`FencedPromotionEngine` 提供
`bootstrap / start_relocation / fail_node / detect_failure / elect_master /
prepare_promotion / publish_atomic_bundle / deliver / mark_cutover /
recover_node / rejoin_with_latest_state / reconcile_recovered_primary /
sync_replica / client_write / refresh_shard / search / process_allocation_tasks`
等方法；所有时间均由 `WriteRequest.sent_at_ms`、`SearchRequest.sent_at_ms`
与各步骤的 `at_ms` 显式给出，保证可复现。

## 测试覆盖

- `tests/test_bounded_and_caps.py`：条目/字节硬上限、LRU、队列背压、
  translog 容量与滚动、验收器五类资源门禁。
- `tests/test_fenced_protocol.py`：`op_id` 幂等、冲突检测、旧主写/refresh/
  分配被围栏、新主切代后服务、租约过期自围栏、relocation target 门禁、
  搜索在途预算、跨 translog 调和（acked 合并 / unacked 隔离）。
- `tests/test_incident_campaigns.py`：硬化主战役零违规且断言全部成立、
  doc-43 最终唯一 token、metrics 隔离、12 种子矩阵；朴素战役复现全部 9 类
  故障码并验证双版本 token 与搜索跳变时间线。
- `tests/test_performance_and_cli.py`：SLO 门禁、`run_acceptance`、包 CLI、
  `validate.py` 子进程与 `validator.py` 门面导入。

## 重要说明

本仓库是**语义验证器与参考状态机**，不是 Elasticsearch 源码补丁，也不操作
真实集群。它把题面中的并发交错压缩为确定性逻辑时间脚本，用于在改造真实
主分片协议前回归安全不变量与 SLO 口径；性能数字是控制面真实计时加固定服务
步长的离线模型，生产验收应以真实集群的故障注入与压测替换。Python 3.9+，
零第三方依赖；`pytest` 也可收集 `tests/` 下的 `unittest` 用例。
