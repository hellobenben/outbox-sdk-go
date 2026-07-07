# outbox-sdk

Go SDK for Outbox Phase 2：业务库 local 写入与 Consumer Confirm。

Module path：`192.168.1.63/yaozai/outbox/outbox-sdk`

## 引用

```go
import (
    "192.168.1.63/yaozai/outbox/outbox-sdk/local"
    "192.168.1.63/yaozai/outbox/outbox-sdk/confirm"
    "192.168.1.63/yaozai/outbox/outbox-sdk/consumer"
)
```

```bash
go get 192.168.1.63/yaozai/outbox/outbox-sdk@v0.1.0
```

私有模块需配置 `GOPRIVATE=192.168.1.63`（若不用 `go.mod` replace）。

消费方 `go.mod` 通过 replace 指向 SDK 源码目录（本地 worktree 或 CI 克隆路径）：

```go
require 192.168.1.63/yaozai/outbox/outbox-sdk v0.1.0
replace 192.168.1.63/yaozai/outbox/outbox-sdk => ../../../outbox-sdk/master
```

CI 在 `go mod download` 前克隆 SDK 到 `../../../outbox-sdk/master`（相对消费方仓库根目录）。

## Producer：同事务写入 local 表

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
    return nil
})
// 在 RabbitMQ 消费循环中：wrapped(ctx, deliveryAdapter)
```

`consumer.Delivery` 接口需暴露 Headers 与 Ack/Nack。

## 契约

须符合 [docs/consumer-contract.md](./docs/consumer-contract.md)：`publish_id` 必填，Confirm 成功后才 Ack。

## 版本

| SDK 版本 | 说明 |
|----------|------|
| v0.1.0   | Phase 1 Confirm 契约（`publishId` 必填）、local.Save、consumer.Wrap |

与 outbox-server Confirm API 版本对齐；SDK minor 变更表示契约变更。
