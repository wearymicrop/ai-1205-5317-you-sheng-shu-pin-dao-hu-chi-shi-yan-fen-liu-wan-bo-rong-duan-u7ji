# 系统设计文档 · 有声书频道互斥实验分流与完播熔断（`audio_ab_sentinel`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：通过半开时间窗与 SQLite WAL 乐观锁治理实验槽位策略版本，采用 Hamilton 最大余额法及显式位图校验生成零重叠互斥流量槽位并绑定策略摘要缓存，利用加盐哈希路由与 SRM 检测分流听书请求，借助前周期防穿越 Welford CUPED 缩减完播方差，结合 Max-shifted LogSumExp 序贯 SPRT 实时监控跳过率与投诉滑坡，触发止损熔断时原子回切槽位至控制基线并落盘凭证。
- 使用者与场景：有声书推荐平台实验负责人配置互斥流量槽位与完播护栏阈值，在发现跳过飙升或完播负向滑坡时自动执行零重叠回切并产出可审计熔断凭证。
- **业务对象与输出**：对象：听书频道推荐互斥流量槽位与跳过率及投诉实时护栏；结果：零重叠互斥槽位生效快照与负向滑坡止损熔断凭证
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 实验策略版本 (`ab_policy_versioner`) | 注册策略草稿、检测生效窗重叠并 CAS 激活 | `POST /api/policies/activate` | `src/audio_ab_sentinel/ab_policy_versioner/policy_ledger.py` `src/audio_ab_sentinel/ab_policy_versioner/contracts.py` `src/audio_ab_sentinel/ab_policy_versioner/service.py` | `tests/test_ab_policy_versioner.py` |
| 互斥流量槽位池 (`exclusive_slot_pool`) | 执行 Hamilton 槽位配额分配、位图防重叠与缓存失效 | `POST /api/slots/allocate` | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py` `src/audio_ab_sentinel/exclusive_slot_pool/contracts.py` `src/audio_ab_sentinel/exclusive_slot_pool/service.py` | `tests/test_exclusive_slot_pool.py` |
| 加盐听众路由 (`listener_salt_router`) | 确定性加盐哈希分桶并核验 SRM 流量均匀性 | `POST /api/router/assign` | `src/audio_ab_sentinel/listener_salt_router/salt_hasher.py` `src/audio_ab_sentinel/listener_salt_router/contracts.py` `src/audio_ab_sentinel/listener_salt_router/service.py` | `tests/test_listener_salt_router.py` |
| CUPED 方差估计 (`cuped_variance_est`) | 校验前周期因果围栏并计算单趟 Welford 协方差 | `POST /api/cuped/estimate` | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py` `src/audio_ab_sentinel/cuped_variance_est/contracts.py` `src/audio_ab_sentinel/cuped_variance_est/service.py` | `tests/test_cuped_variance_est.py` |
| 跳过滑坡护栏 (`skip_drop_guardrail`) | 执行稳定 LogSumExp 序贯 SPRT 与投诉/完播判定 | `POST /api/guardrails/evaluate` | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py` `src/audio_ab_sentinel/skip_drop_guardrail/contracts.py` `src/audio_ab_sentinel/skip_drop_guardrail/service.py` | `tests/test_skip_drop_guardrail.py` |
| 止损熔断器 (`stop_loss_breaker`) | 触发熔断并将受损槽位原子回切至控制基线 | `POST /api/breaker/evaluate-trip` | `src/audio_ab_sentinel/stop_loss_breaker/circuit_breaker.py` `src/audio_ab_sentinel/stop_loss_breaker/contracts.py` `src/audio_ab_sentinel/stop_loss_breaker/service.py` | `tests/test_stop_loss_breaker.py` |
| 实验治理编年史 (`audio_ab_chronicle`) | 落盘零重叠生效快照、熔断凭证并审计槽位守恒 | `GET /api/chronicle/snapshots` | `src/audio_ab_sentinel/audio_ab_chronicle/chronicle_ledger.py` `src/audio_ab_sentinel/audio_ab_chronicle/contracts.py` `src/audio_ab_sentinel/audio_ab_chronicle/service.py` | `tests/test_audio_ab_chronicle.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 离散配额舍入守恒分配 (三等分或小数流量配额经四舍五入后总槽位不等于 `total_slots`) | 各自取整导致总槽位 9999 或 10001 破坏流量守恒 | Decimal 最大余额法（Hamilton 配额）+ 位图满覆盖守恒校验 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:45` | `tests/test_exclusive_slot_pool.py::TestExclusiveSlotPool::test_hamilton_quota_conserves_exact_total_slots` |
| 版本生效时间窗重叠控制 | 同频道先后发布的两版策略 UTC 生效时间窗存在交集；直觉处理易导致：命中哪版策略取决于查询排序 | 半开区间 `[effective_from_ms, effective_to_ms)` 交集检测并拒绝重叠 | `src/audio_ab_sentinel/ab_policy_versioner/policy_ledger.py:63` | `tests/test_ab_policy_versioner.py::TestAbPolicyVersioner::test_overlapping_effective_windows_rejected` |
| 并发更新乐观锁冲突拦截 | 并发熔断回切或陈旧提交覆盖当前已激活的策略版本；直觉处理易导致：后写无条件覆盖导致已熔断实验被旧版本号意外恢复 | SQLite WAL 事务内 CAS `expected_lock_version` 校验，冲突返回 409 | `src/audio_ab_sentinel/core/sentinel_sqlite.py:210` | `tests/test_ab_policy_versioner.py::TestAbPolicyVersioner::test_stale_lock_version_rejected` |
| 极端得分数值溢出稳定性 | 序贯 SPRT 与逻辑回归概率在极端对数几率 `±500` 下计算 `exp`；直觉处理易导致：产生 `inf`/`nan` 或下溢导致误熔断/漏熔断 | Max-shifted `stable_logsumexp` 与 `stable_logistic` 对数域归约 | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py:17` | `tests/test_skip_drop_guardrail.py::TestSkipDropGuardrail::test_extreme_logits_logsumexp_and_logistic_stability` |
| 单趟方差归约与零方差保护 | 大基底时长（`1e8 + delta`）或全常数协变量下 CUPED 方差与协方差失真；直觉处理易导致：`E[X^2]-E[X]^2` 抵消出负方差，或 `Var(X)=0` 除零崩溃 | 单趟 Welford 协方差/方差归约并在 `var_x <= eps` 时置 `theta=0.0` | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py:16` | `tests/test_cuped_variance_est.py::TestCupedVarianceEst::test_welford_bivariate_large_offset_stability` |
| 时序防穿越与折外隔离 | 实验后采集的协变量混入 CUPED 调整，引发因果穿越；直觉处理易导致：使用 `covariate_ts_ms >= exposure_ts_ms` 的样本扭曲处理效应 | `estimate_cuped_with_causal_fence` 拦截曝光后协变量并仅基于洁净基线拟合 `theta` | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py:89` | `tests/test_cuped_variance_est.py::TestCupedVarianceEst::test_post_exposure_covariate_leakage_blocked` |
| 空集与零正样本安全评测 | 冷启动或刚上线实验桶曝光量为 0 时计算跳过率/投诉率；直觉处理易导致：直接 `skips / exposures` 触发 `ZeroDivisionError` | 显式识别 `exposures <= 0` 返回 `EMPTY_EXPOSURE_BUCKET` / `INSUFFICIENT_CONTROL_SAMPLE` | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py:64` | `tests/test_skip_drop_guardrail.py::TestSkipDropGuardrail::test_empty_exposure_bucket_returns_status_without_zero_division` |
| 版本与参数变更缓存自动失效 | 策略依赖图存在环或熔断回切后路由继续命中旧槽位快照缓存；直觉处理易导致：规则拓扑成环死循环，或熔断后旧槽位缓存仍把流量导给故障实验 | DFS DAG 环检测 + 绑定 `policy_digest` 的快照键并在 CAS 变更时强制清理 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:19` | `tests/test_exclusive_slot_pool.py::TestExclusiveSlotPool::test_policy_change_invalidates_slot_cache_snapshot` |
| 熔断回收导致健康听众静默换桶 | 熔断后若按 Hamilton 重排整池，被熔断实验排在排序前列时，后续健康实验区间整体平移，确定性哈希槽位改挂其他实验，听众在无感知下跨桶 | 原地段接管：熔断区间原地转交对照、健康区间逐槽位钉住，相邻同归属区间仅做合并不移动，配合 `SlotReclaimInvariantError` 钉扎校验 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:115` | `tests/test_slot_reclaim_reconciliation.py::TestTrafficReconciliation::test_healthy_listeners_never_silently_rebucketed_any_trip_position` |
| 熔断前后分流异常跨桶串流漏检 | 回收刷新后若路由表错位，健康实验听众被静默重分配却无审计痕迹 | 同一监听者队列在熔断前后快照上重路由，逐条比对产出 `TrafficReconciliationReport`，任何非预期跨桶流转登记为 `CrossBucketStream` | `src/audio_ab_sentinel/stop_loss_breaker/reconciliation.py:18` | `tests/test_slot_reclaim_reconciliation.py::TestTrafficReconciliation::test_reconciliation_detects_injected_healthy_cross_bucket_stream` |

## 4. 核心不变式与一致性约束

- 槽位零重叠守恒：任意生效策略的 `SlotPoolSnapshot` 经显式字节位图验证，区间 $[start_i, end_i)$ 互不相交且总覆盖严格等于 `total_slots`。
- 熔断原子性：触发 `stop_loss_breaker` 时，违例实验权重置零并归还 `control_experiment_id`，锁版本单调递增且旧快照缓存立即失效。
- 熔断原地回收不换桶（INV-09）：熔断后采用原地段接管而非整池 Hamilton 重排。健康（非熔断、非对照）实验的槽位区间逐槽位钉住（pin），确定性加盐路由下健康听众刷新前后分桶严格一致；仅熔断桶的原区间整体转交对照。相邻同归属区间可合并降碎片，但不得移动健康区间。回收后池容量守恒（不新增/删除槽位）、位图无空洞零重叠、每槽位单一归属，并由 `SlotReclaimInvariantError` 在违反时快速失败。
- 熔断前后分流对账（INV-10）：`TrafficReconciliationReport` 在熔断前后两个快照上对同一监听者队列重路由，区分未变分配、熔断→对照的预期回收流，以及任何健康桶异常跨桶串流（`CrossBucketStream` / `HEALTHY_CROSS_BUCKET_STREAM_DETECTED`），对账结果随治理编年史快照与 WAL 过渡日志落盘。

## 5. 运行边界与非目标范围

- 当前序贯监测聚焦有声书频道单层独占实验域，跨独立正交多层联合归因与长期留存回访不在本模块处理范围内。
