# TDD 执行记录

约定：每个行为先写定向失败测试并确认失败原因（红），再做最小实现（绿），最后无行为
变更重构复跑（重构）。证据以「测试名 + 命令 + 结果」记录；真实 PostgreSQL 集成测试在
隔离 schema 内运行，未触碰共享 `postgresql-18`。

全量最终验证（本文件写作时复跑）：

```text
gofmt -l .                                    → 空
go vet ./...                                  → 通过
go build ./...                                → 通过
go test -count=1 ./...                        → ok（protocol/producer/consumer/uuidv7）
OUTBOX_TEST_POSTGRES_DSN=... go test -count=1 ./... → ok（含真实 PostgreSQL）
go test -race -count=1 ./...                  → 未运行（本 Windows 环境无 C 工具链，缺 CGO）
```

## 2.2 / 2.4 协议解码与路由校验

**行为**：信封解码严格拒绝未知字段/尾随 JSON；event_id 仅 UUIDv7 但**混合大小写**；
occurred_at 严格 UTC RFC3339 Z（可选小数秒）；路由精确匹配 source/event_type/route/
version，无回退；跨 Topic 快照乱序时旧快照跳过、独立增量事实仍各自处理。

- 红：新增 `TestEnvelopeAcceptsMixedCaseUUIDv7AndCausation` —— 旧实现
  `validUUIDv7` 要求 `id.String() == value`（强制小写），混合大小写被拒。
  `TestEnvelopeRejectsNonV7VariantInMixedCase` 同时锁定 v7 版本/变体位不变。
- 绿：`protocol/envelope.go` 移除 `id.String() == value`，保留
  `Version()==7 && Variant()==RFC4122`；`validUUID` 对 causation_id 同样放开大小写。
- 复跑：`go test -count=1 ./protocol/` → ok。既有
  `TestEncodeDecodePreservesOriginalBytes`、`TestEnvelopeRejectsInvalidFields`、
  `TestDecodeRejectsUnknownFieldsAndTrailingJSON`、`TestSharedFixtures`、
  `TestRouterExactSourceRouteAndVersion`、`TestRouterRejectsDuplicateAndTopicCollision`、
  `TestSnapshotOrderingKeepsIndependentIncrementalFacts` 全部通过。

vendored 样例 `protocol/testdata/v1/{valid,invalid}/*` 与 schema
`protocol/schema/v1/envelope.schema.json`（sha256
`4ed1d3fde43736560641a0476b864b1394e5de9101b8e4331afe2ee905baf710`）保持三仓一致；
服务端 canonical 样例另在联验时比对，本库保留独立 vendored 副本。

## 3.2 生产端写宿主 PostgreSQL 事务

**行为**：单条与批量写入宿主 `*gorm.DB` 事务；重复键同内容幂等、异内容冲突；批内
冲突在 SQL 前拦截；提交失败/回滚无部分写入（独立连接证明）。

- 红（GORM 迁移）：
  - `go vet` 报 `undefined: testWriter / rawEvent`（内部测试助手跨包不可见），
    `fakeTransactor`/`Scan` 签名不匹配 —— 迁移为 GORM 接口时的编译红。
  - 集成运行报 `Scan error ... converting []uint8 to uint8`（GORM 把 `[]byte` 目标当
    集合扫描 bytea 列）—— 改为 `Row().Scan(&[]byte)` 后绿。
- 绿：`producer/writer.go` 用 `clause.OnConflict{DoNothing:true}` +
  `Create`/`CreateInBatches` 写入，`verify` 回读比对指纹；`buildRows` 在 SQL 前完成
  校验与批内冲突检测。
- 测试：
  - 单元（无 DB）：`TestBuildRowsValidatesAndRoutes`、
    `TestBuildRowsRejectsInvalidEnvelopeBeforeSQL`、
    `TestBuildRowsRejectsIntraBatchConflictAndDedupsIdentical`、
    `TestWriteRawRequiresHostTransaction`、`TestNewWriterRequiresRouter`。
  - 集成（真实 PostgreSQL，独立连接断言）：
    `TestProducerCommitFailureLeavesNoPartialWrite`（可延迟外键在提交时失败 → 0 行）、
    `TestProducerRollbackLeavesNoEvent`、`TestProducerCommitPersistsBatchAndDedupsIdentical`、
    `TestProducerDuplicateSameContentIdempotent`、
    `TestProducerDuplicateDifferentContentConflicts`。
- 复跑：`OUTBOX_TEST_POSTGRES_DSN=... go test -count=1 ./producer/` → ok。

## 4.1 / 4.2 消费循环与 Inbox 事务

**行为**：分区内顺序、分区间有界并行；同组并发重复只跑一次 Handler；跨组独立消费；
业务 + 派生事件 + Inbox 同事务原子回滚；位点只在事务提交后提交且 Inbox 不存已提交
进度；处理失败后重置预取位置、重取该消息不重复副作用。

- 测试（fake Source/Transactor/Repository 控制流）：
  `TestProcessCommitsOnlyAfterHandlerTransaction`（提交后才 Commit 原始位点）、
  `TestProcessCommitFailureThenDuplicateSkipsHandler`、
  `TestProcessConflictAndUnauthorizedNeverReachHandler`、
  `TestProcessPermanentRollsBackBeforeQuarantine`、
  `TestProcessCorruptCanQuarantineAndContinueWhenAuthorized`、
  `TestProcessStaleAssignmentDoesNotHandleOrCommit`、
  `TestRunPreservesPartitionOrderAndBoundedParallelism`、
  `TestRunRetryResetsPrefetchedPosition`。
- 测试（真实 PostgreSQL）：
  `TestConsumerBusinessAndDerivedEventsAreAtomic`（首次失败后三表 0 行、位点不前进；
  重试成功后 business/outbox/inbox 各 1 行；Inbox 的 `source_offset` 为源位点身份而非
  进度）、`TestConsumerConcurrentDuplicateGroupIsolationAndConflict`（同组两并发
  Handler 只跑 1 次，group-b 独立处理，同键异内容隔离到 `inbox_exception` 不覆盖原行）。
- 复跑：`OUTBOX_TEST_POSTGRES_DSN=... go test -count=1 ./consumer/` → ok。

## 4.4 异常隔离与恢复（Go 侧）

**行为**：暂时失败回滚重试；永久拒绝回滚后持久隔离；损坏消息无 event_id 隔离；
同键异内容隔离；强顺序默认停分区 vs `AllowSkip` 隔离后继续；repair/replay 写审计；
重放超出保留窗口拒绝。

- 控制流：`TestProcessPermanentRollsBackBeforeQuarantine`（永久错误回滚后隔离、不推
  位点）、`TestProcessCorruptCanQuarantineAndContinueWhenAuthorized`（AllowSkip 隔离后
  提交并继续）、`TestProcessConflictAndUnauthorizedNeverReachHandler`（强顺序停分区）。
- 纯校验：`TestValidateReplayRejectsRetentionWindow`（边界 offset 通过、更旧拒绝）、
  `TestValidateRecoveryRequiresOperator`。
- 集成（真实 PostgreSQL）：`TestConsumerRecoveryRepairReplayAndRetentionWindow`
  —— 损坏消息隔离到 `inbox_exception`；`Repair` 定位该 `isolated` 行并写
  `operation='repair', outcome='requested'` 审计（`exception_id` 指向隔离行）；`Replay`
  请求位点小于最旧位点返回 `ErrRetentionWindow` 且不写审计；合法 `Replay` 写审计并
  `CompleteRecovery` 记录 `after_source_offset` 与 `succeeded`。
- 复跑：`OUTBOX_TEST_POSTGRES_DSN=... go test -count=1 ./consumer/` → ok。

## 6.1 / 6.3 / 6.4 SDK 迁移与配置

**行为**：移除旧 Confirm/RabbitMQ/MySQL 公共 API；宿主注入依赖；库不提供运行配置
文件与可执行入口；提供迁移对照文档。

- 红：删除 `confirm`、`local`、`internal/testfixtures`、`docs/consumer-contract.md`
  与 pgx 版 `postgres` 包后，`go build ./...` 暴露全部残留引用（`confirm.*`、
  `local.*`、`consumer.Wrap`、RabbitMQ）——即迁移断点。
- 绿：`go.mod` 收敛为 `gorm.io/gorm` + `gorm.io/driver/postgres` +
  `github.com/google/uuid`（pgx 仅作为 postgres 驱动间接依赖）；`go mod tidy` 无残留。
  `README.md` 迁移对照表列明旧 API → 新 API；`grep` 确认无 `confirm/local/RabbitMQ`
  残留。
- 验证：`go mod tidy` 后 `go build ./...` → 通过；README/AGENTS/架构映射记录宿主注入
  与「无运行配置、无可执行进程」。

## 未验证 / 待办

- `go test -race`：本环境无 C 工具链（`gcc` 缺失），race 检测未运行；并发行为已由
  `TestRunPreservesPartitionOrderAndBoundedParallelism` 与
  `TestConsumerConcurrentDuplicateGroupIsolationAndConflict` 覆盖，待有 CGO 环境补跑。
- 真实 Iggy 联验、跨语言互读（Rust/Go）、Relay 领取/写回与观测上报不在本库范围
  （归 outbox-service / Rust SDK 与 7.x 全量验收）。

## 逐事件来源

TestSourceOutsideEnvelope 和 TestAtomicSources 先因缺少 Source、WithSources 和独立列失败。加入宿主快照后，单元测试通过，原库表在真实写入时因缺少 traceparent 失败。升级生产者和派生事件夹具，隔离 PostgreSQL 重跑 go test -count=1 -v ./... 共 57 项通过。覆盖同键重放、来源快照、无效值、内容哈希、事务内可见性和回滚。执行方式见 docs/POSTGRESQL.md 及 AGENTS.md。
