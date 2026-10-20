# Consumer 集成契约

## 处理顺序（MUST，不可调换）

1. 从 RabbitMQ Headers 读取 `event_id`、`event_type`、`publish_id`、`publish_attempt`
2. 校验 Header 格式（见下表）；非法则 Nack，**禁止** Confirm
3. 按 `event_id` 本地幂等检查
4. 解析 body；若为 **poison payload**（不可恢复的格式/类型错误），跳至步骤 6 并以 `result=false` Confirm，**禁止**执行业务副作用
5. 执行业务逻辑，或幂等命中时 **跳过副作用**
6. 调用 Confirm API（**必须**，含幂等跳过、republish、poison payload 场景）
7. Confirm 返回 2xx 后才 MQ Ack
8. Confirm 失败则 Nack

## Confirm 请求

```http
POST /internal/outbox/confirm
X-API-Key: <api-key>
Content-Type: application/json

{
  "eventId": "<headers.event_id>",
  "publishId": "<headers.publish_id>",
  "consumerService": "finance-service",
  "sdkVersion": "v0.1.0",
  "result": true,
  "message": "optional; required when result=false"
}
```

| 字段 | 必填 | 说明 |
|------|------|------|
| eventId | 是 | UUID v7，与 Header `event_id` 完全一致 |
| publishId | 是 | UUID v7，与 Header `publish_id` 完全一致 |
| consumerService | 是 | 固定服务注册名，同一 eventId 按该字段分别确认 |
| sdkVersion | 否 | SDK 自动填写的模块版本；缺省时服务端不覆盖已保存版本 |
| result | 是 | `true` 成功；`false` 业务确定性失败 |
| message | result=false 时必填 | 错误说明 |

## Header 校验（MUST）

| Header | 规则 | 失败 |
|--------|------|------|
| event_id | 非空，UUID v7 | Nack，不 Confirm |
| event_type | 非空 | Nack |
| publish_id | 非空，UUID v7 | Nack |

## Poison payload（MUST）

**定义**：同一 body 重试不可能成功的解析错误，至少包括：

- JSON 语法错误（如未加引号的 key、`json.SyntaxError`）
- JSON 类型与 Consumer 目标结构不匹配（`json.UnmarshalTypeError`）

**处理（Headers 合法后、执行业务前）**：

| 步骤 | 动作 |
|------|------|
| body 解析失败且为 poison | Confirm `result=false`，`message` 必填（错误摘要，≤500 字符） |
| Confirm 2xx | MQ Ack，**禁止** requeue |
| Confirm 409/404（事件已 timeout/failed 等不可 Confirm 态） | MQ Ack 丢弃消息，**禁止** requeue（避免毒消息死循环） |
| Confirm 5xx / 网络失败 | Nack(requeue) |

**与可重试失败的边界**：业务逻辑失败（如 DB 暂不可用）、Confirm 5xx/网络失败仍 Nack(requeue)；poison payload **不得** 无限 requeue。Confirm 返回 409/404 时 Ack 丢弃（outbox-server 侧 `timeout` 状态在部署新版本后可直接 Confirm 闭环）。

## 禁止项（MUST NOT）

- 禁止 Confirm 成功前 Ack
- 禁止直连 Outbox MySQL 或写 `outbox_publish_log`
- 禁止用 `delivery_tag` 代替 `event_id` 调 Confirm
- 禁止省略 Confirm（含 republish / 本地幂等跳过）
- 禁止 Consumer 自行生成 `event_id` 或 `publish_id`

## Republish（MUST）

同一 `event_id` 因 **Admin retry** 或（仅当配置 `republish_on_timeout: true` 时）超时自动 Reconcile 再次投递时，会有新的 `publish_id`：

- 跳过业务副作用（若已处理）
- **仍须** Confirm 新 `publish_id`
- Confirm 2xx 后 Ack

默认策略：**超时只告警，不自动 Republish**；由运维在 Dashboard 确认后调用 Admin retry。

## 多个订阅者

同一 `event_id` 可以投递给多个 `consumerService`。每个订阅者使用自己的 `publish_id`，并各自调用 Confirm。

- 没有 Header `consumer_service` 时，按本进程的 `consumerService` 确认，行为与单订阅者一致。
- Header `consumer_service` 存在且与本进程不一致时，Nack 且不 requeue，禁止执行业务、禁止 Confirm。
- 重复确认同一 `(eventId, consumerService)` 返回 200，不覆盖首次 `consumed_at`。

## Confirm 的 sdkVersion

SDK 在 Confirm 请求里自动带上 `sdkVersion`，值来自构建信息中的模块 `github.com/hellobenben/outbox-sdk`。读不到版本时发送 `unknown`。调用方不能覆盖该字段。服务端缺省该字段时仍接受确认；长度超过 64 时返回 400 且不改变投递状态。

## MQ Headers（Publisher 注入）

| Header | 说明 |
|--------|------|
| event_id | 全链路唯一 ID（UUID v7，写入方生成） |
| event_type | 事件类型 |
| publish_id | 本次物理投递 ID（UUID v7，Publisher 生成） |
| publish_attempt | 该事件第几次投递（int） |
| consumer_service | 按订阅者投递时存在；与本进程不一致则 Nack 且不 Confirm |
| trace_id | 可选，链路追踪 ID |
| idempotency_key | 可选，幂等键 |

AMQP 属性：`MessageId = event_id`（推荐）

## SDK 包

- [x] Go client：`Confirm(ctx, eventID, publishID, service, msg)` — 见 `confirm` 包
- [x] Go client：Consumer 中间件自动 Confirm — 见 `consumer` 包
- [x] Go client：毒消息哨兵错误 `consumer.ErrPoisonPayload`；`Wrap` 识别后 Confirm(false)+Ack；Confirm 404/409 用 `confirm.IsTerminal` 丢弃
- [x] 业务侧 outbox_event_local 写入 helper — 见 `local` 包
