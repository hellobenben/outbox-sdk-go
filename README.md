# outbox-sdk

Go SDK for Outbox Phase 2：业务库 local 写入与 Consumer Confirm。

- Module：`github.com/hellobenben/outbox-sdk`
- 仓库：<https://github.com/hellobenben/outbox-sdk>

## 安装

```bash
go get github.com/hellobenben/outbox-sdk@v0.3.0
```

在 `go.mod` 中：

```go
require github.com/hellobenben/outbox-sdk v0.3.0
```

国内环境可配置 proxy（可选）：

```bash
go env -w GOPROXY=https://goproxy.cn,direct
```

PowerShell 中 `go get` 带版本号时请加引号：

```powershell
go get 'github.com/hellobenben/outbox-sdk@v0.3.0'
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
| v0.3.0   | `consumer.ErrPoisonPayload`、`IsPoisonJSONError`；`Wrap` 毒消息 Confirm(false)+Ack；`confirm.StatusError` / `IsTerminal` |
| v0.2.0   | `local.SaveSession`（sqlx.Session）、`uuidv7.New` |
| v0.1.0   | Phase 1 Confirm 契约（`publishId` 必填）、`local.Save`、`consumer.Wrap` |

与 outbox-server Confirm API 版本对齐；SDK minor 变更表示契约变更。
