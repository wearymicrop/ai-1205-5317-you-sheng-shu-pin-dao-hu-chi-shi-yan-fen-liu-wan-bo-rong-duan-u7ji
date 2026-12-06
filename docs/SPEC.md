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
