# outbox-sdk

Go SDK for the Outbox event relay and consume paths. It is a **library**: the host
application injects its own configuration, GORM database/transaction, clock and
cancellation. There is no service executable, no runtime config file and no
implicit global state in this module.

- Module: `github.com/hellobenben/outbox-sdk-go`
- Go: 1.25

## Packages

| Package | Responsibility |
| --- | --- |
| `protocol` | Immutable v1 event envelope (decode/marshal), static topology router and snapshot classification. |
| `producer` | Writes events into the host-owned `outbox_event` table via a host GORM transaction. |
| `consumer` | Iggy consumption loop with transactional Inbox, manual offset commit and quarantine/recovery. |
| `uuidv7` | UUID v7 generation and validation. |

See [docs/PROJECT_ARCHITECTURE.md](docs/PROJECT_ARCHITECTURE.md) for the module
layout and dependency rules, and [docs/POSTGRESQL.md](docs/POSTGRESQL.md) for the
SQL contract.

## 安装

```bash
go get github.com/hellobenben/outbox-sdk-go
```

```go
require github.com/hellobenben/outbox-sdk-go v2.0.0
```

国内环境可配置 proxy（可选）：

```bash
go env -w GOPROXY=https://goproxy.cn,direct
```

## Producer：随宿主事务写事件

生产端把事件写入宿主已有的 GORM 事务，与业务写入同生共死。SDK **不** Begin /
Commit / Rollback，也不在事务内做任何远程 I/O。

```go
import (
    "github.com/hellobenben/outbox-sdk-go/producer"
    "github.com/hellobenben/outbox-sdk-go/protocol"
)

router, _ := protocol.NewRouter([]protocol.Target{
    {Source: "order-service", EventType: "order.created", Versions: []uint64{1}},
})
writer, _ := producer.NewWriter(router)

err := db.Transaction(func(tx *gorm.DB) error {
    // ... 业务写入 ...
    return writer.Write(ctx, tx, protocol.Envelope{
        EventID:        eventID, // UUID v7，调用方预生成
        EventType:      "order.created",
        EventVersion:   1,
        Source:         "order-service",
        SubjectID:      orderID,
        CorrelationID:  orderID,
        OccurredAt:     time.Now().UTC().Format(time.RFC3339Nano),
        Payload:        []byte(`{"orderId":"123"}`),
    })
})
```

批量写入：

```go
err := db.Transaction(func(tx *gorm.DB) error {
    return writer.WriteBatch(ctx, tx, []protocol.Envelope{e1, e2})
})
```

`WriteRaw` / `WriteRawBatch` 接受原始信封字节，供重试复用。相同 `event_id`
复用相同字节是幂等的；相同 `event_id` 不同内容返回 `producer.ErrEventConflict`，
绝不覆盖原行。

## Consumer：Inbox 幂等消费与手动位点

消费端由宿主注入 `consumer.Source`（Iggy 适配器）、事务运行器、路由、Handler 与
Inbox 仓储。

```go
import (
    "github.com/hellobenben/outbox-sdk-go/consumer"
    "github.com/hellobenben/outbox-sdk-go/protocol"
)

type myRepo struct{ consumer.PostgresRepository } // 见 docs/POSTGRESQL.md

consumer, err := consumer.New(consumer.Config{
    Group:                   "order-service",
    MaxConcurrentPartitions: 4,
    MaxRetries:              3,
    RetryDelay:              2 * time.Second,
    PollInterval:            100 * time.Millisecond,
    AssignmentRefresh:       time.Minute,
}, consumer.Dependencies{
    Source:     myIggySource,          // 宿主实现的 consumer.Source
    Transactor: consumer.TransactorFunc(func(ctx context.Context, fn func(*gorm.DB) error) error {
        return db.WithContext(ctx).Transaction(fn)
    }),
    Router:     router,
    Inbox:      consumer.NewPostgresRepository(),
    Clock:      time.Now,
    Handler: consumer.HandlerFunc(func(ctx context.Context, tx *gorm.DB, msg protocol.Message) error {
        // 业务写入 + 派生事件均使用同一个 tx，原子提交
        if err := tx.Exec("INSERT INTO ...").Error; err != nil { return err }
        return writer.Write(ctx, tx, derived)
    }),
})
if err := consumer.Run(ctx); err != nil { ... }
```

Handler 返回可重试错误（默认）会回滚并退避重试；返回
`consumer.Permanent(err)` 会回滚并持久隔离。位点只在本地事务提交后才用
`Source.Commit` 提交到 Broker，Inbox 不保存“已提交进度”。

## 恢复

```go
repo := consumer.NewPostgresRepository()
err := db.Transaction(func(tx *gorm.DB) error {
    if _, err := repo.Repair(ctx, tx, consumer.RepairRequest{
        Group: "order-service", Delivery: d, Operator: "ops", Reason: "fixed schema",
    }); err != nil { return err }
    return nil
})
```

Replay 会拒绝超出保留窗口的请求（`consumer.ErrRetentionWindow`）：

```go
_, err := repo.Replay(ctx, tx, consumer.ReplayRequest{
    Group: "order-service", Partition: p,
    RequestedOffset: 10, OldestOffset: 5, // 宿主提供 Broker 最旧可读位点
    Operator: "ops", Reason: "replay partition",
})
```

## 迁移：移除旧 Confirm / RabbitMQ / local API

本 SDK v2 是破坏性重构，移除以下 v1 公共 API 及其 MySQL / RabbitMQ / 中心 Confirm
依赖：

| 旧 API | 替代 |
| --- | --- |
| `confirm.Client` / `confirm.Request`（HTTP Confirm） | 消费侧 Inbox 事务提交，不再向中心回执 |
| `consumer.Wrap` / `consumer.Delivery` / `consumer.ErrPoisonPayload` | `consumer.Consumer` + `consumer.Handler` |
| `local.Save` / `local.SaveSession` / `local.SaveBatch`（gorm mysql） | `producer.Writer`（宿主 GORM 事务） |
| RabbitMQ Ack/Nack、`publish_id`、`consumer_service` Header | Iggy 手动位点 `Source.Commit` |
| `internal/testfixtures`、`docs/consumer-contract.md` | `protocol/testdata/v1` |

迁移步骤：先按新契约建本地 `outbox_event` / `inbox_event` / `inbox_exception`
表（见 `schema/postgresql/2026-12-24_001_outbox.sql`），把旧发布日志按原
`event_id` 核对后导入，再切换生产/消费路径。旧 RabbitMQ 位点不能换算为 Iggy
位点；旧 `sent` / `consumed` 记录不能直接当作新链路的成功或位点。

## 版本

| SDK 版本 | 说明 |
| --- | --- |
| v2.0.0 | 重构：本地 outbox/inbox、宿主 GORM 事务、Iggy 手动位点；移除 Confirm/RabbitMQ/local |
| v1.0.0 | Confirm 自动上报 `sdkVersion`（已移除） |

破坏性契约变更在发布说明中标明。当前产品尚未上线，未发布旧接口不做兼容分支。
