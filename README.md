# outbox-sdk

Go SDK for Outbox Phase 2：业务库 local 写入与 Consumer Confirm。

- Module：`github.com/hellobenben/outbox-sdk`
- 仓库：<https://github.com/hellobenben/outbox-sdk>

## 安装

```bash
go get github.com/hellobenben/outbox-sdk@v1.0.0
```

在 `go.mod` 中：

```go
require github.com/hellobenben/outbox-sdk v1.0.0
```

国内环境可配置 proxy（可选）：

```bash
go env -w GOPROXY=https://goproxy.cn,direct
```

PowerShell 中 `go get` 带版本号时请加引号：

```powershell
go get 'github.com/hellobenben/outbox-sdk@v1.0.0'
```

## 引用

```go
import (
    "github.com/hellobenben/outbox-sdk/local"
    "github.com/hellobenben/outbox-sdk/confirm"
    "github.com/hellobenben/outbox-sdk/consumer"
    "github.com/hellobenben/outbox-sdk/uuidv7"
)
```

## Producer：同事务写入 local 表（gorm）

```go
err := db.Transaction(func(tx *gorm.DB) error {
    return local.Save(ctx, tx, local.SaveInput{
        EventID:       eventID, // UUID v7，调用方预生成
        EventType:     "order.created",
        Payload:       `{"orderId":"123"}`,
        SourceService: "order-service",
        SourceDB:      "order_db",
    })
})
```

## Producer：同事务写入 local 表（go-zero sqlx.Session）

```go
eventID, err := uuidv7.New()
// ...
err = model.TransactCtx(ctx, func(ctx context.Context, session sqlx.Session) error {
    // ... 业务写入 ...
    return local.SaveSession(ctx, session, local.SaveInput{
        EventID:       eventID,
        EventType:     "event-type-a",
        Payload:       payloadJSON,
        SourceService: "service-a",
        SourceDB:      "source-db-name",
    })
})
```

`SaveSession` 接受实现 `ExecCtx` 的最小接口，与 `sqlx.Session` 兼容。

## Producer：批量写入（同事务、整批同生共死）

一次同步写多条 local 事件时，使用 `SaveBatch` / `SaveSessionBatch`：

1. **先整批入参校验**（与单条相同：UUID v7 `EventID`、非空 `EventType`/`Payload`/`SourceService`/`SourceDB`），任一失败则**不执行任何 INSERT**。
2. 再一次 multi-INSERT；DB 失败返回 error，由调用方事务回滚 → **写入侧整批同生共死**。
3. 空切片为 no-op（返回 `nil`）。
4. **投递仍按单事件**：Ingestor / Publisher / Confirm 不因批量写入而变成整批发货。

需要与业务数据同生共死时：把 Batch 放进**同一事务**，且**不要吞掉**返回的 error。

```go
// gorm
err := db.Transaction(func(tx *gorm.DB) error {
    // ... 业务写入 ...
    return local.SaveBatch(ctx, tx, []local.SaveInput{
        {EventID: id1, EventType: "sync.item", Payload: p1, SourceService: "sync-svc", SourceDB: "biz"},
        {EventID: id2, EventType: "sync.item", Payload: p2, SourceService: "sync-svc", SourceDB: "biz"},
    })
})
```

```go
// go-zero sqlx.Session
err = model.TransactCtx(ctx, func(ctx context.Context, session sqlx.Session) error {
    // ... 业务写入 ...
    return local.SaveSessionBatch(ctx, session, inputs)
})
```

适用量级：几十条；超大批次请调用方自行拆分，避免触及 `max_allowed_packet`。

## Consumer：Confirm Client

```go
client := confirm.NewClient(confirm.Config{
    BaseURL: "http://outbox-server:8080",
    APIKey:  "secret",
})
err := client.Confirm(ctx, confirm.Request{
    EventID: eventID, PublishID: publishID,
    ConsumerService: "order-consumer", Result: true, Message: "ok",
})
```

## Consumer：中间件

```go
wrapped := consumer.Wrap(client, "order-consumer", func(ctx context.Context, eventID, eventType string) error {
    // 业务逻辑；幂等命中可跳过副作用
    if err := json.Unmarshal(body, &payload); err != nil {
        if consumer.IsPoisonJSONError(err) {
            return fmt.Errorf("%w: %v", consumer.ErrPoisonPayload, err)
        }
        return err // 可恢复失败 → Nack requeue
    }
    return nil
})
// 在 RabbitMQ 消费循环中：wrapped(ctx, deliveryAdapter)
```

`consumer.Delivery` 接口需暴露 Headers 与 Ack/Nack。

Confirm 会自动带上 `sdkVersion`，值来自构建信息里模块 `github.com/hellobenben/outbox-sdk` 的版本；读不到时发送 `unknown`。调用方不能覆盖该字段。

消息 Header 含有 `consumer_service` 且与 `Wrap` 的服务名不一致时，Nack 且不 Confirm、不执行业务。没有该 Header 时保持原有确认流程。同一 `event_id` 按 `consumerService` 分别确认。

### 毒消息（Poison payload）

Handler 返回（或 wrap）`consumer.ErrPoisonPayload` 时，`Wrap` 会：

1. `Confirm(result=false, message=错误摘要)`
2. Confirm 2xx → Ack
3. Confirm 404/409（`confirm.IsTerminal`）→ Ack 丢弃，禁止 requeue
4. Confirm 5xx / 网络失败 → Nack(requeue)

未使用 `Wrap`、自行调 Confirm 时，也可直接：

```go
if errors.Is(err, consumer.ErrPoisonPayload) {
    confErr := client.Confirm(ctx, confirm.Request{
        EventID: eventID, PublishID: publishID,
        ConsumerService: "order-consumer", Result: false, Message: truncate(err.Error(), 500),
    })
    if confErr == nil || confirm.IsTerminal(confErr) {
        return d.Ack(false)
    }
    return d.Nack(false, true)
}
```

## 契约

须符合 [docs/consumer-contract.md](./docs/consumer-contract.md)：`publish_id` 必填，Confirm 成功后才 Ack。

## 版本

| SDK 版本 | 说明 |
|----------|------|
| v1.0.0   | Confirm 自动上报 `sdkVersion`；`Wrap` 在 Header `consumer_service` 与本进程不一致时 Nack 且不 Confirm |
| v0.4.0   | `local.SaveBatch` / `SaveSessionBatch`（写入侧批量原子插入，非 BREAKING） |
| v0.3.0   | `consumer.ErrPoisonPayload`、`IsPoisonJSONError`；`Wrap` 毒消息 Confirm(false)+Ack；`confirm.StatusError` / `IsTerminal` |
| v0.2.0   | `local.SaveSession`（sqlx.Session）、`uuidv7.New` |
| v0.1.0   | Phase 1 Confirm 契约（`publishId` 必填）、`local.Save`、`consumer.Wrap` |

兼容新增 API 以 minor 发布。与 outbox-server Confirm API 版本对齐；破坏性契约变更须在发布说明中标明。
