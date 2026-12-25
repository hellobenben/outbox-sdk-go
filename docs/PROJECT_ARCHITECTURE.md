# outbox-sdk 架构映射

Standards: Go v2.0.1 428e3e152d30a097f80210aba0eb71385bc2b48f

## 实际结构

本库为宿主业务服务提供事件生产与消费能力，按职责拆分五个包，无 `internal/app`
服务分层、无 `cmd`、无部署清单。

| 包 | 角色 | 说明 |
| --- | --- | --- |
| `protocol` | 协议契约 | v1 信封 `Envelope`/`Decode`/`Marshal`、静态拓扑 `Router`、快照分类 `ClassifyForSubject`。纯逻辑，无 IO。 |
| `producer` | 生产端口 | `Writer` 把事件写入宿主 `*gorm.DB` 事务内的 `outbox_event`。 |
| `consumer` | 消费端口 | `Consumer`（循环 + `Process`）、`Source`/`Transactor`/`Handler`/`Repository` 端口、`PostgresRepository` 与恢复审计。 |
| `uuidv7` | 通用工具 | UUID v7 生成与校验。 |
| `schema/postgresql` | 数据库脚本 | 版本化纯 SQL 迁移。 |

依赖方向：`producer` → `protocol`；`consumer` → `protocol`、`producer`（派生事件）
、`gorm.io/gorm`；`protocol`/`uuidv7` 无内部依赖。生产路径仅依赖 GORM、pgx 驱动的
postgres 驱动与 google/uuid，符合 G01「依赖指向消费方契约」。

## 领域、事务与查询

**数据库对象**（C03）：`outbox_event`、`outbox_retry_audit`、`inbox_event`、
`inbox_exception`、`inbox_recovery_audit`，定义见
`schema/postgresql/2026-12-24_001_outbox.sql` 与
[docs/POSTGRESQL.md](POSTGRESQL.md)。

**全部写入方**：

- `outbox_event`：仅 `producer.Writer`（宿主事务内 `INSERT ... ON CONFLICT (event_id)
  DO NOTHING` + 回读校验）。Relay 的领取/写回不在此库。
- `inbox_event`：仅 `consumer.PostgresRepository` 的 `Claim`（以
  `status='processed'` 直接插入，与业务/派生事件同事务提交）。
- `inbox_exception`：仅 `consumer.PostgresRepository` 的 `Quarantine`（损坏/冲突/
  永久拒绝的隔离行）。
- `inbox_recovery_audit`：仅 `consumer.PostgresRepository`（repair/replay 请求与
  `CompleteRecovery` 结果）。

**事务边界**：生产端由宿主已有事务承载；消费端由宿主注入的 `Transactor` 运行
`Claim → Handler（业务 + 派生事件）` 同一事务，Handler 失败整体回滚，
位点只在事务提交后用 `Source.Commit` 提交。SDK 不 Begin/Commit/Rollback，不在事务内
远程 I/O。

**并发与回滚验证**：`producer/postgres_integration_test.go` 用独立连接证明提交失败
与回滚无部分写入；`consumer/postgres_integration_test.go` 验证同组并发重复去重、跨组
独立、业务 + 派生事件原子回滚、提交后不存位点、失败后重置预取位置。

## 配置与部署

本模块无部署进程、无运行参数，故 G03 文件配置**不适用**。宿主显式注入
`consumer.Config`、路由、`Transactor`、`Source`、时钟与取消；`producer.NewWriter`
注入路由。集成测试的数据库连接从环境变量 `OUTBOX_TEST_POSTGRES_DSN` 读取，
不使用版本控制文件保存真实凭据。

## 验证命令

```sh
gofmt -l .
go vet ./...
go build ./...
go test -count=1 ./...
go test -race -count=1 ./...   # 需 CGO
OUTBOX_TEST_POSTGRES_DSN="host=127.0.0.1 port=55439 user=outbox password=outbox_test_only dbname=outbox sslmode=disable" go test -count=1 ./...
```

## 例外

- 无 `cmd`/`internal/app`/`deploy`：本库是类库，服务端专属结构按
  `outbox-project-adoption`「类库适配」判定不适用。
- 无 GORM AutoMigrate：数据库结构由纯 SQL 迁移管理，符合 C03/G02。

## 差距与计划

- `consumer.Source` 的 Iggy 具体适配器在本库外（宿主实现）；本库只定义端口并用
  fake Source 验证循环语义。真实 Iggy 联验归 `outbox-service` / Rust SDK 与 7.x
  全量验收。
- `go test -race` 在本 Windows 环境缺 C 工具链无法运行，已记录缺测原因。
