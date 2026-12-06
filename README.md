> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# audio_ab_sentinel — 有声书频道互斥实验分流与完播滑坡熔断治理系统

基于 Python 3.11 纯标准库构建的听书频道推荐 A/B 实验分流与实时止损治理引擎，提供基于最大余额法的零重叠互斥槽位分配、半开时间窗与乐观锁策略版本控制、前周期防穿越 CUPED 方差缩减、LogSumExp 序贯 SPRT 跳过/投诉护栏与自动止损回切凭证落账。

## 架构与模块（严格 DAG）

- `src/audio_ab_sentinel/core/sentinel_sqlite.py`: SQLite WAL 持久化存储、乐观锁 CAS 更新、槽位快照缓存与熔断凭证流水表。
- `src/audio_ab_sentinel/ab_policy_versioner/`: 互斥槽位策略版本注册、半开 UTC 生效窗冲突检测与 CAS 激活传播（M1）。
- `src/audio_ab_sentinel/exclusive_slot_pool/`: Hamilton 最大余额法槽位取整、位图零重叠校验、熔断原地段接管回收与策略摘要缓存失效（M2）。
- `src/audio_ab_sentinel/listener_salt_router/`: 加盐 BLAKE2b 确定性分流与样本比例失衡 (SRM) 监测（M3）。
- `src/audio_ab_sentinel/cuped_variance_est/`: 单趟 Welford 协方差估计与严格曝光前协变量因果门控（M4）。
- `src/audio_ab_sentinel/skip_drop_guardrail/`: LogSumExp 序贯 SPRT 跳过率飙升、完播滑坡与投诉率护栏（M5）。
- `src/audio_ab_sentinel/stop_loss_breaker/`: 止损熔断状态机、原子化原地槽位回收（健康听众不换桶）与熔断前后分流对账（M6）。
- `src/audio_ab_sentinel/audio_ab_chronicle/`: 全链路治理编排、槽位守恒核验、跨桶串流审计与 WAL 凭证回放（M7）。

## 快速运行（Python 3.11 纯标准库）

```bash
# 运行全部单元测试
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 运行健康实验演示
PYTHONPATH=src python3 -m audio_ab_sentinel.cli demo

# 运行退化与止损熔断演示（时间窗重叠、陈旧锁冲突、CUPED 穿越拦截、空桶保护、完播滑坡熔断）
PYTHONPATH=src python3 -m audio_ab_sentinel.cli degraded

# 启动标准库 HTTP JSON 服务（默认端口 8000，Compose 映射 18417）
PYTHONPATH=src python3 -m audio_ab_sentinel.server --host 0.0.0.0 --port 8000
```

## Docker Compose 启动

```bash
docker compose up --build
curl http://127.0.0.1:18417/healthz
curl http://127.0.0.1:18417/routes
```
