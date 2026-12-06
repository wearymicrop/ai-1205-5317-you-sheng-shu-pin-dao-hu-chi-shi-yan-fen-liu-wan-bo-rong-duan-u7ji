# 规格契约 · audio_ab_sentinel

## 1. 互斥槽位与版本生效契约

1. **半开生效时间窗**：
   策略生效区间为半开毫秒区间 $[t_{\text{from}}, t_{\text{to}})$。同域非取代态策略满足：
   $$\text{overlap}(A, B) \iff A_{\text{from}} < B_{\text{to}} \land B_{\text{from}} < A_{\text{to}}$$
   重叠注册抛出 `WindowOverlapError` (HTTP 409)。
2. **Hamilton 最大余额槽位守恒**：
   总槽位数 $S$（默认 $10000$）按实验权重 $w_i$ 分配：
   $$q_i = \left\lfloor \frac{w_i}{\sum_j w_j} S \right\rfloor, \quad r_i = \frac{w_i}{\sum_j w_j} S - q_i$$
   按余数 $r_i$ 降序（同余数按 `experiment_id` 升序）逐一补足 $S - \sum_i q_i$ 个槽位，严格保证 $\sum_i \text{slots}_i = S$，并通过显式字节位图校验区间 $[s_i, e_i)$ 零重叠、无越界。

## 2. CUPED 因果门控与 Welford 协方差

1. **曝光前协变量门控**：
   每个样本必须满足 $t_{\text{covariate}} < t_{\text{exposure}}$；违例样本计入 `leaked_covariates_rejected` 并隔离，严禁参与 $\theta$ 拟合或处理组差值估计。
2. **单趟 Welford 协方差估计**：
   $$\theta = \begin{cases} \frac{\text{Cov}(X_{\text{pre}}, Y_{\text{post}})}{\text{Var}(X_{\text{pre}})}, & \text{Var}(X_{\text{pre}}) > 10^{-12} \\ 0.0, & \text{otherwise} \end{cases}$$
   $$Y_{\text{cuped}} = Y_{\text{post}} - \theta (X_{\text{pre}} - \mu_X)$$

## 3. 序贯 SPRT 护栏与止损熔断

1. **数值稳定 LogSumExp 与 Log-Odds**：
   $$\text{LogSumExp}(v) = m + \ln\sum_k \exp(v_k - m), \quad m = \max_k v_k$$
   在 $\pm 500$ 极端对数似然下不出现 `NaN` 或 `Inf`。
2. **空桶与零分母保护**：
   对照桶或实验桶曝光量为 0 时，返回 `EMPTY_EXPOSURE_BUCKET` 或 `INSUFFICIENT_CONTROL_SAMPLE` 状态码而不触发除零异常。
3. **熔断与缓存失效**：
   任一实验触发 `SKIP_RATE_SPRT_BREACH`、`SKIP_RATE_LIFT_EXCEEDED`、`CUPED_COMPLETION_SLIDE` 或 `COMPLAINT_RATE_SPIKE` 时，`stop_loss_breaker` 通过 CAS 乐观锁将违例实验权重清零并归还控制基线，同时清空旧 `policy_digest` 对应的槽位快照缓存。
4. **熔断原地段回收与听众不换桶契约**：
   熔断回收采用原地段接管（in-place segment takeover），不再按 Hamilton 重排整个槽位池：违例实验的原槽位区间 `[s_i, e_i)` 整体转交 `control_experiment_id`，所有健康（非熔断、非对照）实验的槽位区间逐槽位保持不变；相邻且归属同一实验的区间允许合并以减少碎片，但绝不移动任何健康区间。回收必须同时满足：
   - 全池槽位无空洞、零重叠，显式字节位图满覆盖且 `sum(slots) == total_slots`，回收重跑不新增也不删除任何槽位，每个槽位仅归属一个实验；
   - 无论被熔断实验在排序中处于何处，健康实验听众的确定性加盐哈希槽位与分桶在刷新前后完全一致，禁止静默换桶；
   - 仅允许“熔断桶 → 对照桶”这一条预期回收流向，其计入 `reclaimed_to_control`。
5. **熔断前后分流对账**：
   `stop_loss_breaker` 对同一监听者队列在熔断前、后两个 `SlotPoolSnapshot` 上分别确定性重路由并产出 `TrafficReconciliationReport`：未变分配计入 `unchanged_assignments`，熔断桶转入对照计入 `reclaimed_to_control`，其余任何健康桶之间（或健康桶与对照桶之间）的跨桶流转都登记为 `CrossBucketStream` 并置 `healthy_listeners_rebucketed=true`、状态码 `HEALTHY_CROSS_BUCKET_STREAM_DETECTED`，不得漏检。
