# Performance Evidence

本页记录可复现的本地基线，不将单机短时结果表述为生产容量承诺。原始结果见 [`create-summary.json`](../performance/results/create-summary.json)、[`lifecycle-summary.json`](../performance/results/lifecycle-summary.json) 和 [`benchmark.txt`](../performance/results/benchmark.txt)。

## 测试环境

测试时间：2026-07-11 UTC。

| 项目 | 配置 |
| --- | --- |
| 主机 | DigitalOcean Regular，4 vCPU，7.8 GiB RAM，无 Swap |
| Go | 1.22.2，linux/amd64 |
| Docker | 29.1.3 |
| API | 单容器，`DATABASE_MAX_CONNECTIONS=20` |
| PostgreSQL | 18 Alpine，单容器 |
| RabbitMQ | 4.1 Management Alpine，单容器 |
| Outbox | 4 workers，batch 50，单 Publisher Confirm channel |
| k6 基线场景 | 0.55.0 |

所有服务共享这台机器，因此结果包含 Docker、数据库和消息队列之间的资源竞争，不包含公网延迟。

## HTTP + PostgreSQL + Outbox

### 3000 VU 低频在线用户

流量在 3 分钟内逐步升至 3000 VU，满载保持 5 分钟，再用 1 分钟降至 0。

每个用户每 5–15 秒执行一次操作，其中 95% 查询同一工单，5% 创建新工单。该模型用于模拟“用户保持在线并偶尔操作”，不包含登录，也不等价于 3000 个请求同时到达。

| 指标 | 结果 |
| --- | ---: |
| 最大 VU | 3,000 |
| 满载持续时间 | 5 分钟 |
| HTTP 请求数 | 127,124 |
| 全程平均吞吐 | 229.41 req/s |
| 查询请求 | 120,821 |
| 创建请求 | 6,302 |
| 检查通过率 | 100% |
| HTTP 错误率 | 0% |
| 整体 Median | 40.02 ms |
| 整体 P95 | 60.99 ms |
| 整体 P99 | 82.96 ms |
| 整体 Max | 406.36 ms |
| 查询 P95 / P99 | 60.27 / 80.59 ms |
| 创建 P95 / P99 | 73.87 / 132.15 ms |

服务端观测到的峰值：

| 指标 | 峰值 |
| --- | ---: |
| Go API CPU / 内存 | 31.30% / 111.20 MiB |
| PostgreSQL CPU / 内存 | 55.50% / 129.80 MiB |
| RabbitMQ CPU / 内存 | 129.68% / 160.70 MiB |
| PostgreSQL 总连接 / active | 21 / 5 |
| Outbox pending/processing | 10 |
| Outbox dead | 0 |

测试结束后 Outbox 全部进入 `published`，应用和依赖健康检查正常。

该结果用于证明本场景能够稳定支持 3000 在线 VU，不能据此推导系统的极限容量，也不代表 3000 个请求在同一时刻到达。

原始结果：[`k6 summary`](../performance/results/online-3000-summary.json)、[`服务端指标摘要`](../performance/results/online-3000-server-summary.txt)。

### 创建工单

参数：constant arrival rate，100 iterations/s，30 秒。每次请求包含 PostgreSQL 业务写入、幂等记录和 Outbox 写入。

| 指标 | 结果 |
| --- | ---: |
| 请求数 | 3,001 |
| 实际吞吐 | 99.96 req/s |
| 错误率 | 0% |
| Median | 6.51 ms |
| P90 | 13.02 ms |
| P95 | 16.89 ms |
| P99 | 54.96 ms |
| Max | 165.70 ms |

### 完整状态机

参数：20 VU，30 秒。每次 iteration 顺序执行创建、分配、接单、开始、完成和评价，共 6 个事务请求。

| 指标 | 结果 |
| --- | ---: |
| 完整流程 | 2,238 |
| HTTP 请求数 | 13,428 |
| HTTP 吞吐 | 444.97 req/s |
| 完整流程吞吐 | 74.16 flows/s |
| 检查通过率 | 100% |
| HTTP 错误率 | 0% |
| Median | 40.65 ms |
| P90 | 68.94 ms |
| P95 | 79.94 ms |
| P99 | 106.99 ms |
| Max | 175.22 ms |

阈值为错误率 `<1%`、P95 `<150 ms`、P99 `<300 ms`，本次全部通过。

## 异步链路边界

HTTP 成功不代表异步事件已经全部送达。完整流程压测结束后观察到 Outbox 峰值积压 9,543 条；当前单 Confirm channel 的持续发布能力约为 100 events/s，积压随后自动清空。

这说明当前同步写路径可承受的吞吐高于异步发布路径。若业务要求事件低延迟，应优先实现 Publisher channel pool 或批量发布，并增加 `outbox_oldest_pending_age` 告警。增加 HTTP VU 不能解决这个瓶颈。

## Go Microbenchmarks

三次运行的范围：

| Benchmark | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 并行创建，内存适配器 | 22,336-23,214 | 2,896-3,069 | 43 |
| 幂等重放，内存适配器 | 9,696-10,745 | 1,392 | 26 |

Microbenchmark 只用于观察核心代码回归，不能替代上面的系统压测。

## 复现

```bash
make benchmark
DURATION=30s RATE=100 make perf-create
DURATION=30s VUS=20 make perf-lifecycle
HOLD_DURATION=5m make perf-online-3000
```

脚本、阈值和环境变量位于 `performance/`。对比优化前后数据时，应保持机器、数据量、连接池、VU/rate 和持续时间一致，并至少运行三轮。
