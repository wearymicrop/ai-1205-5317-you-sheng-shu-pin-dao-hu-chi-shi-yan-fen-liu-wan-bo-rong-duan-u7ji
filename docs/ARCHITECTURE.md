# 架构与核心设计 · audio_ab_sentinel — 有声书频道互斥实验分流与完播滑坡熔断治理系统

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：通过半开时间窗与 SQLite WAL 乐观锁治理实验槽位策略版本，采用 Hamilton 最大余额法及显式位图校验生成零重叠互斥流量槽位并绑定策略摘要缓存，利用加盐哈希路由与 SRM 检测分流听书请求，借助前周期防穿越 Welford CUPED 缩减完播方差，结合 Max-shifted LogSumExp 序贯 SPRT 实时监控跳过率与投诉滑坡，触发止损熔断时原子回切槽位至控制基线并落盘凭证。
- **业务场景**：有声书推荐平台实验负责人配置互斥流量槽位与完播护栏阈值，在发现跳过飙升或完播负向滑坡时自动执行零重叠回切并产出可审计熔断凭证。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 实验策略版本 (`ab_policy_versioner`) | 注册策略草稿、检测生效窗重叠并 CAS 激活 | `src/audio_ab_sentinel/ab_policy_versioner/policy_ledger.py` `src/audio_ab_sentinel/ab_policy_versioner/contracts.py` `src/audio_ab_sentinel/ab_policy_versioner/service.py` | `tests/test_ab_policy_versioner.py` |
| 互斥流量槽位池 (`exclusive_slot_pool`) | 执行 Hamilton 槽位配额分配、位图防重叠与缓存失效 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py` `src/audio_ab_sentinel/exclusive_slot_pool/contracts.py` `src/audio_ab_sentinel/exclusive_slot_pool/service.py` | `tests/test_exclusive_slot_pool.py` |
| 加盐听众路由 (`listener_salt_router`) | 确定性加盐哈希分桶并核验 SRM 流量均匀性 | `src/audio_ab_sentinel/listener_salt_router/salt_hasher.py` `src/audio_ab_sentinel/listener_salt_router/contracts.py` `src/audio_ab_sentinel/listener_salt_router/service.py` | `tests/test_listener_salt_router.py` |
| CUPED 方差估计 (`cuped_variance_est`) | 校验前周期因果围栏并计算单趟 Welford 协方差 | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py` `src/audio_ab_sentinel/cuped_variance_est/contracts.py` `src/audio_ab_sentinel/cuped_variance_est/service.py` | `tests/test_cuped_variance_est.py` |
| 跳过滑坡护栏 (`skip_drop_guardrail`) | 执行稳定 LogSumExp 序贯 SPRT 与投诉/完播判定 | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py` `src/audio_ab_sentinel/skip_drop_guardrail/contracts.py` `src/audio_ab_sentinel/skip_drop_guardrail/service.py` | `tests/test_skip_drop_guardrail.py` |
| 止损熔断器 (`stop_loss_breaker`) | 触发熔断并将受损槽位原子回切至控制基线 | `src/audio_ab_sentinel/stop_loss_breaker/circuit_breaker.py` `src/audio_ab_sentinel/stop_loss_breaker/contracts.py` `src/audio_ab_sentinel/stop_loss_breaker/service.py` | `tests/test_stop_loss_breaker.py` |
| 实验治理编年史 (`audio_ab_chronicle`) | 落盘零重叠生效快照、熔断凭证并审计槽位守恒 | `src/audio_ab_sentinel/audio_ab_chronicle/chronicle_ledger.py` `src/audio_ab_sentinel/audio_ab_chronicle/contracts.py` `src/audio_ab_sentinel/audio_ab_chronicle/service.py` | `tests/test_audio_ab_chronicle.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | 三等分或小数流量配额经四舍五入后总槽位不等于 `total_slots`：Decimal 最大余额法（Hamilton 配额）+ 位图满覆盖守恒校验 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:45` | `tests/test_exclusive_slot_pool.py::TestExclusiveSlotPool::test_hamilton_quota_conserves_exact_total_slots` |
| INV-02 | 同频道先后发布的两版策略 UTC 生效时间窗存在交集：半开区间 `[effective_from_ms, effective_to_ms)` 交集检测并拒绝重叠 | `src/audio_ab_sentinel/ab_policy_versioner/policy_ledger.py:63` | `tests/test_ab_policy_versioner.py::TestAbPolicyVersioner::test_overlapping_effective_windows_rejected` |
| INV-03 | 并发熔断回切或陈旧提交覆盖当前已激活的策略版本：SQLite WAL 事务内 CAS `expected_lock_version` 校验，冲突返回 409 | `src/audio_ab_sentinel/core/sentinel_sqlite.py:210` | `tests/test_ab_policy_versioner.py::TestAbPolicyVersioner::test_stale_lock_version_rejected` |
| INV-04 | 序贯 SPRT 与逻辑回归概率在极端对数几率 `±500` 下计算 `exp`：Max-shifted `stable_logsumexp` 与 `stable_logistic` 对数域归约 | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py:17` | `tests/test_skip_drop_guardrail.py::TestSkipDropGuardrail::test_extreme_logits_logsumexp_and_logistic_stability` |
| INV-05 | 大基底时长（`1e8 + delta`）或全常数协变量下 CUPED 方差与协方差失真：单趟 Welford 协方差/方差归约并在 `var_x <= eps` 时置 `theta=0.0` | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py:16` | `tests/test_cuped_variance_est.py::TestCupedVarianceEst::test_welford_bivariate_large_offset_stability` |
| INV-06 | 实验后采集的协变量混入 CUPED 调整，引发因果穿越：`estimate_cuped_with_causal_fence` 拦截曝光后协变量并仅基于洁净基线拟合 `theta` | `src/audio_ab_sentinel/cuped_variance_est/cuped_estimator.py:89` | `tests/test_cuped_variance_est.py::TestCupedVarianceEst::test_post_exposure_covariate_leakage_blocked` |
| INV-07 | 冷启动或刚上线实验桶曝光量为 0 时计算跳过率/投诉率：显式识别 `exposures <= 0` 返回 `EMPTY_EXPOSURE_BUCKET` / `INSUFFICIENT_CONTROL_SAMPLE` | `src/audio_ab_sentinel/skip_drop_guardrail/sprt_monitor.py:64` | `tests/test_skip_drop_guardrail.py::TestSkipDropGuardrail::test_empty_exposure_bucket_returns_status_without_zero_division` |
| INV-08 | 策略依赖图存在环或熔断回切后路由继续命中旧槽位快照缓存：DFS DAG 环检测 + 绑定 `policy_digest` 的快照键并在 CAS 变更时强制清理 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:19` | `tests/test_exclusive_slot_pool.py::TestExclusiveSlotPool::test_policy_change_invalidates_slot_cache_snapshot` |
| INV-09 | 熔断回收若整池 Hamilton 重排，被熔断实验排序靠前时健康实验区间平移、听众静默换桶：原地段接管（熔断区间原地转交对照、健康区间逐槽位钉住、相邻同归属区间合并不移动）+ `SlotReclaimInvariantError` 钉扎/守恒校验 | `src/audio_ab_sentinel/exclusive_slot_pool/slot_allocator.py:115` | `tests/test_slot_reclaim_reconciliation.py::TestInPlaceSlotReclaim::test_tripped_first_treatment_pins_healthy_intervals_and_gives_control_segments` |
| INV-10 | 熔断刷新后健康桶异常跨桶串流无审计痕迹：同一监听者队列在熔断前后快照上确定性重路由并产出 `TrafficReconciliationReport`，非预期跨桶流转登记为 `CrossBucketStream` | `src/audio_ab_sentinel/stop_loss_breaker/reconciliation.py:18` | `tests/test_slot_reclaim_reconciliation.py::TestTrafficReconciliation::test_reconciliation_detects_injected_healthy_cross_bucket_stream` |
