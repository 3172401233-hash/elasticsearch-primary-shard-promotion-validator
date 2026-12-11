# 设计文档：主分片失效并发下的单主围栏与原子状态绑定

## 1. 事故根因复盘

题面场景中四类控制面动作在同一时间窗内交错：

1. 承载 `orders-000001/0` 主分片的 `node-a` 同时是初始 master，进程崩溃后
   剩余 master 候选 `node-b/node-c` 重新选举（master term 1→2）。
2. 延迟提升把 `node-b` 上的副本提升为新 primary，但提升前没有确认副本
   translog 包含全部已回执操作；旧主 translog 中存在已确认但未复制的条目
   （`EXT-1002`/`EXT-1005`），新主从较短的历史继续提交。
3. 一次进行中的 primary relocation（`node-a → node-d`，target 仍在
   COPYING）属于旧路由代次；失败后旧 relocation target 没有被显式围栏，
   旧分配任务仍可能在旧节点上执行。
4. mapping v2、ingest pipeline v2、alias rollover 作为三次独立控制更新
   分发给节点，传播延迟不同；节点本地表处于“半更新”状态，请求可以用
   pipeline v2 + mapping v1 + alias gen1 这类从不共存于任一集群状态的组合
   处理结果。

后果是同一 `op_id` 在两个 primary 代次产生不同版本坐标
（`t1-s12-v2` vs `t2-s12-v2`），客户端重试在旧主恢复后命中未围栏节点，
搜索在旧主/新主/追平副本之间轮询返回跳变结果。

朴素引擎 `LegacyPromotionEngine` 按上述语义建模，验收器必须在其轨迹上稳定
检出全部故障码；硬化引擎 `FencedPromotionEngine` 在同一组意图下把危险动作
拒绝或安全调和，验收器审计零违规。

## 2. 形式化不变量

设集群状态版本为 `s`，每个分片 `k` 在状态 `s` 中的路由项为
`R(k,s)=(p(k,s), term(k,s), fence(k,s), replicas(k,s), reloc(k,s))`。

- **I1 单主唯一**：对任意已发布状态 `s`，`R(k,s).primary_node` 唯一；
  在切代时刻 `cut(k)` 之后，只有 `p(k,s*)` 上持有匹配
  `(term, fence)` 且写门打开的副本可以提交。
- **I2 旧代次静默**：`cut(k)` 之后，来自旧 `(node, term)` 的写、refresh、
  副本分配全部被拒绝；旧 relocation target 的任何写/refresh/分配被拒绝。
- **I3 已确认不丢**：对每个客户端回执的外部操作 `o`，新权威主的规范日志
  中存在同一 `op_id` 的已确认提交；恢复合并后仍存在。
- **I4 外部操作单版本**：每个 `op_id` 在规范日志与客户端回执中只对应一个
  版本 token `(term,seq,doc_version)` 与同一 payload 摘要；同 `op_id`
  不同内容是硬冲突，系统 fail-closed。
- **I5 状态绑定完整**：每个请求记录其固定的状态版本 `s_req`，实际使用的
  `(mapping_version, pipeline_version, alias_generation)` 必须等于
  快照 `S(s_req)` 中的三元组；mapping/alias/pipeline/路由提升在同一版本
  原子发布。
- **I6 搜索一致**：收敛后同一逻辑查询的所有已服务结果返回相同版本 token
  集合；非当前主/未追平/围栏副本不得服务搜索。
- **I7 恢复预算**：`cut(k)-failure_detected <= 5000 ms`（虚拟时间）。
- **I8 资源有界**：shard 副本数/每节点 shard 数、translog 条目与字节、
  待分配任务数与字节、在途搜索数与结果字节、集群状态版本与字节均有硬上限，
  超限 fail-closed 或背压拒绝。
- **I9 爆炸半径隔离**：与故障分片无关的索引（`metrics/0` 在 `node-c`）
  全程读写成功且版本稳定。

`InvariantValidator` 对 `CampaignResult` 的轨迹、回执、搜索探针、绑定记录
和最终证据逐项计算上述不变量，产出 `CheckResult` 与 `Finding`。

## 3. 硬化协议时序（主战役种子 7）

```
t=0      bootstrap 状态 v1：orders/0 主 node-a term1 fence10001；
         副本 node-b/node-c（ISR）；metrics/0 主 node-c（隔离索引）
t=200    启动 relocation reloc-orders-0：状态 v2，target node-d COPYING
         （复制前缀 seq<=8），分配任务入有界队列
t=350/380/395  EXT-1001/EXT-1002(doc-43 v1→v2)/EXT-1005 写主并同步复制
         到 b,c 后回执；t=398 注入崩溃窗口未确认尾 EXT-TAIL-1
t=400    node-a 崩溃（实例 DEAD、写门关闭）
t=450    master 故障检测，恢复时钟起点
t≈1000   node-b/node-c 法定人数选举 node-b 为 master，master_term=2
t≈1060   prepare_promotion：同步屏障核对全部 acked op 均在候选日志；
         分配新 primary_term=2 与新 fence token
t≈1366   原子 bundle 发布状态 v3，一个快照同时包含：
           - orders/0 提升 node-b term2 fence10003
           - mapping orders-000001/orders-000002 = map-v2（新增 category）
           - pipeline orders-enrich = pipe-v2（set_pipeline_tag）
           - alias orders-current: alias-gen-2 → orders-000002
           - 取消 relocation reloc-orders-0，node-d 旧 target 置 FENCED
           - 新副本布局 c(caught)/d(recovering) 与 gen2 分片路由
t≈1366+  依次投递 v3 到 b（切代点 cutover，recovery≈916ms）、c、d
t+120    分配队列处理：旧 relocation 任务按 v2<v3 且已取消→CANCELLED；
         新 replacement 任务在 d 上建副本
t+260    sync_replica(d) 补齐 seq9..13，标记 caught_up
t+150..550 搜索探针：陈旧 pin v1 打已宕机 a → NODE_UNAVAILABLE；
         b/d/c 对 doc-43 均返回唯一 token t1-s12-v2
t_rec≈2400  node-a 恢复 → rejoin 握手应用最新状态 → 旧主副本降级 FENCED
         t_rec+40  陈旧客户端用 term1/fence10001 重试 EXT-1002 到 a
                   → STALE_PRIMARY_TERM/PRIMARY_FENCED 拒绝
         t_rec+70  同 op 改路由到新主 b → 本地 op_id 去重，返回原回执
                   （duplicate=True，token 仍为 t1-s12-v2）
         t_rec+110 refresh(a) → STALE_REFRESH_FENCED
         t_rec+150 旧分配任务尝试 → STALE_STATE_ALLOCATION 拒绝
         t_rec+250 reconcile：合并 a 独有 acked（本战役无缺失），
                   隔离未确认尾 EXT-TAIL-1
         t_rec+320 sync_replica(a) 追平；t_rec+400 发布 v4 把 a 加为副本
t_rec+500..  轮转 a/b/c/d 的 doc-43 搜索全部返回 t1-s12-v2
t=4600   经新 alias 的 EXT-2200 写落到 orders-000002/0（node-c），
         回执绑定 (v4, map-v2, pipe-v2, alias-gen-2)
t=4700   alias 搜索 doc-9001 命中，绑定同一完整状态
```

12 个种子只扰动选举/屏障/投递/恢复时长与探针轮转，恢复时间最大值
`1229 ms`（验收四战役最大值 `1278 ms`），远低于 `5000 ms`。

## 4. 关键机制说明

### 4.1 代次与围栏

- `ClusterStateSnapshot.version` 单调递增且不可变；`BoundedMap` 保留有限
  历史版本（默认 16 / 2 MiB），客户端可 pin 旧版本但节点只接受顺序应用。
- 每次分片主任期有 `primary_term`（对齐 Elasticsearch primary term 语义）
  与进程内单调 `fence_token`。写路径同时校验节点角色、写门、
  `(claimed_term, claimed_fence)` 与租约有效期；任一不匹配即拒绝且不产生
  任何日志。
- 租约由 master 周期续租；短 TTL 测试证明分区且无法续租的旧主会在租约
  过期后自我关闭写门（`LEASE_EXPIRED`）。
- 旧主恢复必须先走 rejoin 握手应用最新状态，才允许以副本身份参与；
  “先服务后同步”的路径在模型中不存在。

### 4.2 幂等与调和

- 所有外部写要求 `op_id`；translog 条目携带 `op_id/doc_id/payload 摘要/
  doc_version/term/seq/state_version` 与校验和。
- 同节点重放由 translog `find_op` 幂等返回原回执；集群回执表提供第二层
  去重。跨代次调和以 `op_id` 为键而非 `seq`（分歧日志会复用 seq）。
- `reconcile_logs`：已确认记录按 `(ack_at, term, seq, op_id)` 确定性排序
  重建规范日志，同一 `op_id` 的相同重试去重；不同 payload/版本判为冲突；
  未确认尾记录隔离。该规则保证“已确认不丢、同一外部操作只有一个版本”。

### 4.3 原子状态绑定

`publish_atomic_bundle` 在一次快照构造中同时落盘路由提升、mapping 版本、
pipeline 版本与 alias 代次，并生成覆盖全部内容的 digest。请求解析时从同一
快照读取 alias→index、mapping 与 pipeline；`binding_records` 记录实际
三元组，校验器回查对应版本快照，任何错配都报 `MIXED_STATE_BINDING`。

### 4.4 搜索一致性

搜索入口先获取有界在途槽位，再按**最新权威路由**校验目标副本身份与追平
状态；响应命中携带提交坐标与请求快照三元组。战役用轮转探针覆盖
primary/已追平副本/恢复中旧主/未追平 target，证明拒绝路径与稳定服务路径
并存且结果不跳变。

### 4.5 资源账本

`ResourceLimits` 为五类状态给出真实上限；`BoundedMap` 同时统计条目与
近似字节（对象 `estimated_bytes` 优先），`BoundedQueue` 与 `Translog`
维护增量字节计数（避免全量序列化的二次复杂度）。超限默认 fail-closed；
搜索槽位与分配队列在引擎入口转换为 `SEARCH_BUDGET_EXCEEDED` /
`ALLOCATION_QUEUE_FULL` 背压回执。验收 `resource_cap_gate` 逐一构造
超限场景验证。

## 5. 验收映射

| 需求条款 | 自动化证据 |
| --- | --- |
| 每 shard/alias 每代次唯一有效 primary | `test_incident_campaigns` + 校验 I1；报告 `unique_primary_per_routing_generation` |
| 旧主/旧 target/旧状态不得写、refresh、分配 | `test_fenced_protocol.FencingTests`；战役 `guard_evidence` 五项断言；校验 `old_generation_quiesced` |
| 已确认文档不丢 | `test_reconcile...`、`test_main_campaign...`；校验 `acked_documents_durable`；朴素对照产出 `ACKED_DOCUMENT_LOST` 证明检查有效 |
| 同一外部操作不产生两个版本 | `test_idempotency...`、`test_duplicate_external_op...`；校验 `one_version_per_external_op` |
| mapping/alias/pipeline 绑定同一完整状态 | `test_hardened...atomic`、`test_legacy...mixed`；校验 `atomic_state_binding` |
| 恢复 ≤ 5 s | 矩阵 12 种子 + 4 战役；`recovery_gate_passed`，实测最大 1278 ms |
| 吞吐 ≥ 基线 75% | `test_performance...` + `deterministic_slo_model`；门禁值 `throughput_ratio=0.968`（真实配对微基准参考约 0.982） |
| 搜索 P99 增加 ≤ 20% | 同上；门禁值 `p99_overhead_ratio=1.028`（真实微基准参考约 1.051，噪声不参与判定） |
| 五类内存真实上限 | `test_bounded_and_caps`、`resource_cap_gate`；`resource_caps_passed` |
| 未受影响索引稳定 | `test_unaffected_metrics_index_stable`；校验 `unaffected_index_stable` |
| 可重复/可回归 | `./run_checks.sh`、33 个 unittest（`unittest`/`pytest` 均可）、种子固定（7/42/123/2024、矩阵 1001..1012） |

## 6. 边界与后续

本验证器是离线语义模型：时间为逻辑毫秒，复制/选举耗时由确定性时序参数
表达，性能数字含固定服务步长。迁移到真实 Elasticsearch 改造时，可将
`FencedPromotionEngine` 的门禁顺序映射到 `IndexShard` 状态机、
`ClusterState` 版本发布与 `primary_term`/lease 校验，并以真实故障注入
（断网、kill -9、磁盘满、延迟投递）替换脚本事件；资源上限可映射到
circuit breaker、translog flush 阈值与搜索/分配线程池队列。
