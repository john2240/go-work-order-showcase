# Reliability Evidence

可靠性结论由自动化测试验证，不依赖手工截图。集成测试使用 Testcontainers 启动 PostgreSQL 18 和 RabbitMQ 4.1。[`integration-tests.txt`](../performance/results/integration-tests.txt) 是 2026-07-11 在 Linux 上保存的成功运行快照，覆盖当时的 PostgreSQL 和 RabbitMQ 场景；后来加入的 Inbox 重复投递用例见 [`integration_test.go`](../integration/integration_test.go)，应通过当前 CI 或本地 `make integration` 重新验证。快照是可审计的历史证据，不表述为最新代码的完整运行结果。

## 已验证场景

| 场景 | 注入方式 | 自动化断言 |
| --- | --- | --- |
| 事务原子性 | 制造重复 Outbox event ID | 第二个工单、幂等记录和事件全部回滚；第一个事务不受影响 |
| 并发分配 | 两个 goroutine 使用相同 version 分配同一工单 | 一个成功、一个 `ErrVersionConflict`；最终 version=2，只有胜者生效 |
| 多 worker 抢占 | 两个 worker 同时执行 `FOR UPDATE SKIP LOCKED` | 10 条事件全部被领取且没有重复 ID |
| worker 崩溃 | 领取事件后不 ACK，等待 150 ms 租约过期 | 租约有效期内不能被抢；过期后另一 worker 接管，attempts=2 |
| 发布瞬时失败 | fake publisher 第一次返回 broker unavailable | Outbox 保留事件并退避，第二次发布成功，事件不再可领取 |
| 消费持续失败 | RabbitMQ handler 连续失败到达重试上限 | 消息被 NACK 且进入 durable dead-letter queue |
| Broker 网络中断 | Docker pause RabbitMQ，等待发布超时，再 unpause | 同一个 Publisher 丢弃失效 channel，重新连接并成功 Confirm |
| 重复投递 | 同一 event ID 发布两次 | inbox 主键吸收重复，`inbox_events` 只有一行，业务 handler 只执行一次 |

## 运行方式

完整验证：

```bash
make integration
```

只验证 PostgreSQL：

```bash
go test -tags=integration -count=1 -run 'TestPostgres' -v ./integration
```

只验证 RabbitMQ 故障：

```bash
go test -tags=integration -count=1 -run TestRabbitMQDeadLetterAndPublisherReconnect -v ./integration
```

这些测试需要本机 Docker 权限。容器使用随机宿主端口，测试结束后由 Testcontainers 清理，不会复用开发数据库。

## 投递语义

系统提供 at-least-once 投递，而不是 exactly-once：

1. 业务状态、幂等响应和 Outbox event 在同一个 PostgreSQL 事务中提交。
2. Publisher 只有收到 RabbitMQ Confirm 后才将事件标记为 published。
3. 发布成功但更新 published 状态前进程退出时，事件可能再次发布。
4. 下游必须使用 event ID 建立唯一约束或 inbox 表实现幂等消费。

这个边界是协议语义，不应通过“尽量不重复”掩盖。示例消费者用持久化 inbox 落实了第 4 条：投递先以 `ON CONFLICT (id) DO NOTHING` 写入 `inbox_events` 再 ACK，重复投递被主键吸收；独立的 inbox processor 通过 `SKIP LOCKED` 租约领取事件并带退避重试。由于处理和标记 processed 不在同一原子操作内，processor 的业务 handler 本身仍需对 event ID 幂等。
