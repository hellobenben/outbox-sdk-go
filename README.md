# outbox-sdk

Go SDK for Outbox Phase 2：业务库 local 写入与 Consumer Confirm。

Module path：`github.com/hellobenben/outbox-sdk`  
仓库：<https://github.com/hellobenben/outbox-sdk>

## 引用

```go
import (
    "github.com/hellobenben/outbox-sdk/local"
    "github.com/hellobenben/outbox-sdk/confirm"
    "github.com/hellobenben/outbox-sdk/consumer"
)
```

## 安装

公开仓库，直接 `go get`（公网 proxy 即可）：

```bash
go env -w GOPROXY=https://goproxy.cn,direct
go get github.com/hellobenben/outbox-sdk@v0.1.0
```

在 `go.mod` 中：

```go
require github.com/hellobenben/outbox-sdk v0.1.0
```

PowerShell 请加引号：

```powershell
go get 'github.com/hellobenben/outbox-sdk@v0.1.0'
```

**同时开发 SDK 与消费方**（vrspace-workspace 多 worktree）：使用仓库根目录 `go.work`，Go 会优先用本地 `worktrees/outbox-sdk/master`，无需改 `go.mod`。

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
        EventType:     "data:room:post:dev:vrspace",
        Payload:       payloadJSON,
        SourceService: "vr-space-api-edge",
        SourceDB:      "vr_space",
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
| v0.2.0   | `local.SaveSession`、`uuidv7.New`（sqlx Producer） |
| v0.3.0   | `consumer.ErrPoisonPayload` 与 Wrap 毒消息处理 |
| v0.4.0   | `local.SaveBatch` / `SaveSessionBatch`（写入侧批量原子插入，非 BREAKING） |

本变更为**兼容新增 API**，建议发 **v0.4.0**（minor）。与 outbox-server Confirm API 版本对齐；SDK minor 中破坏性契约变更需在发布说明中标明。

Tag 示例：

```bash
git tag v0.4.0
git push upstream v0.4.0   # 或按团队发布流程推送到官方仓
```
