# PostgreSQL SQL 契约

本 SDK 使用宿主提供的 GORM 事务读写本地表。表结构由版本化 SQL 脚本
`schema/postgresql/2026-12-24_001_outbox.sql` 管理，**不使用 GORM AutoMigrate**。
宿主负责执行迁移；SDK 只依据下述列名与约束写入。

该脚本与权威源
`outbox-service/migrations/local/2026-12-24_001_outbox_inbox.sql` 保持一致的列名与约束
（去 schema 限定）。SDK 额外保留一张 `inbox_recovery_audit` 恢复审计表（见下文），
权威源按列名对齐（`stream`/`topic`/`partition_id`/`source_offset`）。

## 隔离与权限

每个业务库包含 `outbox_event`、`outbox_retry_audit`、`inbox_event`、`inbox_exception`
与 `inbox_recovery_audit` 五张表。生产端 Relay 只持有 `outbox_event` /
`outbox_retry_audit` 的必要权限，消费端只持有 `inbox_event` / `inbox_exception` /
`inbox_recovery_audit` 的必要权限，均不越权访问中心观测库。

## outbox_event（生产端）

宿主将可写 schema 放在 search_path 首位，在原表建成后执行 `schema/postgresql/2026-12-31_001_event_source.sql`。使用 outbox-service 管理的业务库时由服务迁移统一执行，并复核角色。仅给生产者插入和验证、Relay 读取的必要权限。两个可空 text 列 traceparent 和 tracestate 分别限制为 55 和最多 512 字节。旧行保持 NULL，来源随事件删除，回退旧写入程序可保留列。

宿主在进入事务前按事件 ID 收集可信 SDK 注入的值，通过 `Writer.WithSources` 生成该批次专用的写入器，沿用原单写、批写和事务方法。缺失或不合法的可选来源不阻止写入。不可使用信封 trace_id 充当父级。重放保留原行，不修改信封、内容哈希或已保存来源。

| 列 | 类型 | 说明 |
| --- | --- | --- |
| `traceparent` | `text` | 受控来源，允许为空 |
| `tracestate` | `text` | 仅在具有合法来源时可选 |
| `event_id` | `uuid PRIMARY KEY` | 信封 event_id，唯一身份 |
| `envelope` | `bytea NOT NULL` | 原始信封字节，重发复用、绝不改写 |
| `content_hash` | `bytea NOT NULL` | 信封内容 SHA-256（32 字节） |
| `event_type` | `text NOT NULL CHECK (length > 0)` | 信封事件类型 |
| `source` | `text NOT NULL CHECK (length > 0)` | 信封来源 |
| `subject_id` | `text NOT NULL CHECK (length > 0)` | 分区键（信封 subject_id） |
| `correlation_id` | `text NOT NULL CHECK (length > 0)` | 信封关联标识 |
| `route` | `text` | 可选路由覆盖 |
| `event_version` | `integer NOT NULL CHECK (> 0)` | 信封版本 |
| `occurred_at` | `timestamptz NOT NULL` | 信封发生时间（UTC） |
| `stream` | `text NOT NULL` | 路由 Stream（source） |
| `topic` | `text NOT NULL` | 路由 Topic（event_type 或 event_type.route） |
| `status` | `text NOT NULL DEFAULT 'pending'` | Relay 管理：`pending` / `publishing` / `published` / `failed` |
| `retry_count` | `integer NOT NULL DEFAULT 0` | Relay 管理 |
| `version` | `bigint NOT NULL DEFAULT 0` | Relay 领取写回的乐观版本 |
| `lease_owner` / `lease_until` | `text` / `timestamptz` | Relay 租约 |
| `next_attempt_at` | `timestamptz NOT NULL DEFAULT now()` | Relay 领取调度 |
| `last_error` / `published_at` | `text` / `timestamptz` | Relay 结果 |
| `observation_version` | `bigint NOT NULL DEFAULT 1` | Relay 观测版本 |
| `reported_observation_version` | `bigint NOT NULL DEFAULT 0` | Relay 已上报观测版本 |
| `created_at` / `updated_at` | `timestamptz NOT NULL DEFAULT now()` | 数据库默认 |

SDK 写入身份、信封、路由和可选来源列，包括 `event_id`、`envelope`、`content_hash`、`event_type`、
`source`、`subject_id`、`correlation_id`、`route`、`event_version`、`occurred_at`、
`stream`、`topic`、`traceparent`、`tracestate`。其余 Relay 管理列保持数据库默认值。插入使用
`ON CONFLICT (event_id) DO NOTHING`，随后回读并比对 `envelope`；相同字节幂等，
不同字节返回 `producer.ErrEventConflict`，绝不覆盖。

索引：`outbox_event_claim_idx`、`outbox_event_observation_idx`、
`outbox_event_cleanup_idx` 供 Relay 有界领取、观测与清理。

## inbox_event（消费端）

| 列 | 类型 | 说明 |
| --- | --- | --- |
| `consumer` | `text NOT NULL` | 逻辑消费组 |
| `event_id` | `uuid NOT NULL` | 信封事件 ID（复合主键之一） |
| `envelope` | `bytea NOT NULL` | 原始信封字节 |
| `content_hash` | `bytea NOT NULL` | 信封内容 SHA-256（32 字节） |
| `status` | `text NOT NULL` | `processed` / `retryable` / `rejected` / `parked` |
| `stream` / `topic` | `text NOT NULL` | 分区归属 |
| `partition_id` | `integer NOT NULL CHECK (>= 0)` | 分区 |
| `source_offset` | `bigint NOT NULL CHECK (>= 0)` | 源位点，作为身份而非“已提交进度” |
| `detail` | `text` | 附加说明 |
| `observation_version` | `bigint NOT NULL DEFAULT 1` | 观测版本 |
| `reported_observation_version` | `bigint NOT NULL DEFAULT 0` | 已上报观测版本 |
| `created_at` / `updated_at` | `timestamptz NOT NULL DEFAULT now()` | 数据库默认 |

约束：`PRIMARY KEY (consumer, event_id)`。

SDK 语义：

- `Claim`：`INSERT ... ON CONFLICT (consumer, event_id) DO NOTHING`，新行以
  `status='processed'` 直接写入（无中间 in-flight 状态）。该行与业务写入、派生事件在
  同一宿主事务中提交，处理器失败则整体回滚。命中新行返回 `inserted`；未命中则回读
  `content_hash`，相同为 `duplicate`、不同为 `conflict`。
- 位点提交只发生在业务事务提交之后（`Source.Commit`），不写入本表“已提交进度”列。

## inbox_exception（消费端隔离）

| 列 | 类型 | 说明 |
| --- | --- | --- |
| `exception_id` | `bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY` | 隔离自增 |
| `consumer` | `text NOT NULL` | 逻辑消费组 |
| `event_id` | `uuid`（可空） | 可解码时填 event_id；损坏消息为 NULL |
| `envelope` | `bytea NOT NULL` | 原始内容（损坏时为原始 body） |
| `content_hash` | `bytea NOT NULL` | 内容 SHA-256（32 字节） |
| `stream` / `topic` | `text NOT NULL` | 分区归属 |
| `partition_id` | `integer NOT NULL CHECK (>= 0)` | 分区 |
| `source_offset` | `bigint NOT NULL CHECK (>= 0)` | 源位点 |
| `reason` | `text NOT NULL` | 隔离原因（≤1024 字符） |
| `status` | `text NOT NULL DEFAULT 'isolated'` | `isolated` / `resolved` |
| `created_at` | `timestamptz NOT NULL DEFAULT now()` | 隔离时间 |
| `resolved_at` | `timestamptz` | 解决时间 |

约束：`UNIQUE (consumer, stream, topic, partition_id, source_offset, reason)`。

SDK 语义：

- `Quarantine`：`INSERT ... ON CONFLICT (consumer, stream, topic, partition_id,
  source_offset, reason) DO NOTHING`，将损坏消息（无 event_id）、同键异内容、永久
  拒绝写入 `isolated` 行。

## inbox_recovery_audit（恢复审计）

| 列 | 类型 | 说明 |
| --- | --- | --- |
| `audit_id` | `bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY` | 审计自增 |
| `exception_id` | `bigint REFERENCES inbox_exception(exception_id)`（可空） | repair 指向被隔离行 |
| `consumer` / `stream` / `topic` | `text NOT NULL` | 目标 |
| `partition_id` | `integer NOT NULL CHECK (>= 0)` | 目标分区 |
| `operation` | `text NOT NULL` | `repair` / `replay` |
| `requested_source_offset` / `before_source_offset` / `after_source_offset` | `bigint CHECK (>= 0)` | 请求位点 / 前后进度 |
| `operator` | `text NOT NULL` | 操作者 |
| `reason` | `text NOT NULL` | 原因 |
| `outcome` | `text NOT NULL` | `requested` / `succeeded` / `failed` |
| `detail` | `text` | 附加说明 |
| `created_at` | `timestamptz NOT NULL DEFAULT now()` | 请求时间 |
| `completed_at` | `timestamptz` | 完成时间 |

SDK 语义：

- `Repair`：定位一条 `isolated` 的 `inbox_exception`（按 consumer/stream/topic/
  partition_id/source_offset），写入 `operation='repair', outcome='requested'` 审计行，
  并将 `exception_id` 指向该隔离行。
- `Replay`：先校验 `RequestedOffset >= OldestOffset`，否则返回
  `consumer.ErrRetentionWindow` 且不写审计；通过后写
  `operation='replay', outcome='requested', requested_source_offset=...` 审计行。
- `CompleteRecovery`：把审计行更新为 `succeeded`/`failed` 并写 `after_source_offset`
  与 `completed_at`。

## 命名

迁移脚本命名遵循 `YYYY-MM-DD_NNN_name.sql`（如 `2026-12-24_001_outbox.sql`）。所有
DDL 均为纯 SQL，无存储过程、无业务触发器、无自定义业务函数。
