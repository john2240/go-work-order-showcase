# Go Work Order Showcase

[![CI](https://github.com/john2240/go-work-order-showcase/actions/workflows/ci.yml/badge.svg)](https://github.com/john2240/go-work-order-showcase/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.26+-00ADD8?logo=go)](https://go.dev/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

简体中文 | [English](README.en.md)

一个围绕工单状态流转构建的 Go 后端示例


> 默认配置仅用于本地开发。Compose 中的服务端口只绑定 `127.0.0.1`，API 本身不包含认证功能。

## 特性

- 工单状态机：`pending -> assigned -> accepted -> processing -> completed -> reviewed`
- 基于版本号的乐观锁，并发更新冲突返回 `409 Conflict`
- `Idempotency-Key + request hash` 实现写请求幂等
- 业务状态、幂等响应和 Outbox 事件在同一 PostgreSQL 事务中提交
- `FOR UPDATE SKIP LOCKED`、worker 租约、指数退避和失败恢复
- RabbitMQ Publisher Confirm、mandatory return、ACK/NACK 和 DLQ
- 泛型有界 Worker Pool、超时控制和优雅关闭
- Prometheus 指标、结构化日志和 OpenTelemetry tracing
- 单元测试、race detector、Testcontainers 集成测试和 k6 压测

## 架构

```text
HTTP API
   |
Application Service ---- Domain State Machine
   |
   +---- PostgreSQL Transaction
           |-- work_orders
           |-- idempotency_keys
           `-- outbox_events
                     |
              Outbox Dispatcher
                     |
               Worker Pool
                     |
          RabbitMQ Publisher Confirm
                     |
             Consumer -> ACK / DLQ
```

代码依赖方向保持为：

```text
domain -> application / ports -> adapters / transport
```

详细设计见 [架构文档](docs/ARCHITECTURE.md)。

## 快速开始

### 环境要求

- Go 1.26+
- Docker Compose v2，用于完整环境和集成测试

### 内存模式

不需要 PostgreSQL 和 RabbitMQ，适合快速查看 API：

```bash
make test
make run
```

```bash
curl http://127.0.0.1:8088/readyz
curl http://127.0.0.1:8088/metrics
```

### 完整环境

启动 PostgreSQL 18、RabbitMQ 4.1、数据库迁移和应用：

```bash
make compose-up
docker compose ps
```

| 服务 | 地址 |
| --- | --- |
| API | `http://127.0.0.1:8088` |
| Metrics | `http://127.0.0.1:8088/metrics` |
| PostgreSQL | `127.0.0.1:5433` |
| RabbitMQ Management | `http://127.0.0.1:15673` |

RabbitMQ 本地账号为 `workorder/workorder`。其他环境变量见 [配置参考](docs/CONFIGURATION.md)。

停止服务：

```bash
make compose-down
```

## API 示例

创建工单：

```bash
curl -i -X POST http://127.0.0.1:8088/orders \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: create-demo-1' \
  -d '{"applicant_id":"11111111-1111-1111-1111-111111111111","title":"出口报关材料审核"}'
```

响应中的 `ETag` 是当前工单版本。修改工单时需要通过 `If-Match` 提交这个版本：

```bash
curl -i -X POST http://127.0.0.1:8088/orders/ORDER_ID/assign \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: assign-demo-1' \
  -H 'If-Match: "1"' \
  -d '{"actor_id":"33333333-3333-3333-3333-333333333333","provider_id":"22222222-2222-2222-2222-222222222222"}'
```

后续接口依次为 `/accept`、`/start`、`/complete` 和 `/review`。完整请求和响应定义见 [OpenAPI 3.1](api/openapi.yaml)。

## 一致性设计

### 并发更新

工单更新使用 `WHERE id = $1 AND version = $2`。两个请求携带相同版本并发执行时，只有一个请求能够更新成功，另一个请求会得到版本冲突。

### 请求幂等

相同 `Idempotency-Key` 和相同请求内容会返回第一次保存的结果；复用 key 但修改请求内容会被拒绝。客户端可以在超时后安全重试。

### Transactional Outbox

HTTP 成功表示业务状态和待发送事件已经一起写入 PostgreSQL，并不表示 RabbitMQ 已经完成投递。Outbox worker 收到 Publisher Confirm 后才会将事件标记为 `published`。

消息采用 at-least-once 语义。下游消费者仍然需要根据 event ID 做幂等处理。

## 测试

```bash
make test          # 单元测试、HTTP 测试和仓库契约测试
make race          # Go race detector
make integration   # PostgreSQL / RabbitMQ Testcontainers 测试
make benchmark     # 核心代码 benchmark
make check         # 完整质量门禁
```

集成测试覆盖：

- PostgreSQL 事务回滚
- 两个管理员并发分配
- 多 worker 使用 `SKIP LOCKED` 抢占任务
- worker 租约过期接管
- Outbox 发布失败后重试
- 消费失败进入 DLQ
- RabbitMQ 网络中断后的 Publisher 重连

故障注入方式和断言见 [可靠性验证](docs/RELIABILITY.md)。

## 性能

测试环境：DigitalOcean Regular，4 vCPU / 7.8 GiB RAM，PostgreSQL 18 和 RabbitMQ 4.1 与应用运行在同一台主机。

| 场景 | 吞吐 | P95 | P99 | 错误率 |
| --- | ---: | ---: | ---: | ---: |
| 创建工单 | 99.96 req/s | 16.89 ms | 54.96 ms | 0% |
| 20 VU 完整六步流程 | 444.97 HTTP req/s | 79.94 ms | 106.99 ms | 0% |
| 3000 VU 低频在线用户 | 229.41 req/s（全程平均） | 60.99 ms | 82.96 ms | 0% |

3000 VU 场景中，每个用户每 5–15 秒操作一次，95% 为查询、5% 为创建；满载保持 5 分钟，共完成 127,124 个请求。它证明的是 3000 用户同时在线的低频访问，不代表 3000 个请求在同一时刻到达。

当前异步链路使用单 RabbitMQ Confirm channel，持续发布能力约为 100 events/s。高比例写入时，HTTP 写入速度超过这个值会造成 Outbox 临时积压。这是目前明确的性能边界，详细数据见 [性能报告](docs/PERFORMANCE.md) 和 [原始结果](performance/results)。

## 项目结构

```text
.
├── api/                    # OpenAPI 契约
├── cmd/server/             # 程序入口
├── docs/                   # 架构、配置、性能和可靠性文档
├── integration/            # Testcontainers 集成测试
├── internal/
│   ├── adapters/           # PostgreSQL、RabbitMQ 和内存适配器
│   ├── application/        # 应用用例
│   ├── domain/             # 状态机和领域事件
│   ├── outbox/             # Outbox dispatcher
│   ├── platform/           # Worker Pool
│   └── transport/          # HTTP API
├── migrations/             # PostgreSQL migration
└── performance/            # benchmark 和 k6 场景
```

## 文档

- [架构设计](docs/ARCHITECTURE.md)
- [配置参考](docs/CONFIGURATION.md)
- [性能报告](docs/PERFORMANCE.md)
- [可靠性验证](docs/RELIABILITY.md)
- [贡献指南](CONTRIBUTING.md)
- [安全策略](SECURITY.md)


## 参与贡献

提交代码前请阅读 [CONTRIBUTING.md](CONTRIBUTING.md) 和 [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md)。使用问题见 [SUPPORT.md](SUPPORT.md)，安全问题请按 [SECURITY.md](SECURITY.md) 私下报告。

## License

[MIT](LICENSE) © john2240
