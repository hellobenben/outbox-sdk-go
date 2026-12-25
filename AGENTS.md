# outbox-sdk

Go 库：本地 outbox 生产端与 Iggy 消费端（Inbox 幂等 + 手动位点 + 隔离恢复）。
Standards: Go v2.0.1 428e3e152d30a097f80210aba0eb71385bc2b48f

## 阅读路径

先读工作空间宪法与 Git 工作流；核实 engineering-standards 快照
`v2.0.1` / `428e3e152d30a097f80210aba0eb71385bc2b48f`，按需读
`golang/README.md`、共同规则 C01/C05、`golang/TESTING.md` 与本项目
[架构映射](docs/PROJECT_ARCHITECTURE.md)。

## 项目约束

- **库，非服务**：宿主显式注入配置、GORM 数据库/事务、时钟、取消与
  `consumer.Source`。本模块无 `cmd`、无运行配置文件、无独立可执行入口，也不为
  模板增设空模块或部署清单。
- **事务底线**：`producer.Writer` 与 `consumer` 只使用宿主传入的 `*gorm.DB`
  事务，绝不 Begin / Commit / Rollback，绝不在事务内执行远程 I/O。
- **协议契约**：`protocol` 是跨语言 v1 信封唯一实现；语义与
  `protocol/schema/v1/envelope.schema.json` 完全一致。改动信封字段须同步
  schema、正反样例与 Rust 库。event_id 为 UUIDv7（混合大小写），occurred_at 严格
  UTC RFC3339 Z。
- **数据库**：表结构只用 `schema/postgresql/YYYY-MM-DD_NNN_name.sql` 纯 SQL 管理，
  禁止 GORM AutoMigrate、存储过程与业务触发器。列名与约束见
  [docs/POSTGRESQL.md](docs/POSTGRESQL.md)，新增/调整迁移须同步该文档与集成测试。
- **TDD**：新行为先写失败测试（红）→ 最小实现（绿）→ 重构复跑，证据写入
  [docs/TDD.md](docs/TDD.md)。
- **依赖**：生产路径只依赖 `gorm.io/gorm`、`gorm.io/driver/postgres`、
  `github.com/google/uuid`。禁止引入 Web 框架、消息客户端或其他隐式全局状态。
- **安全**：禁止在代码、注释或版本控制文件里硬编码真实凭据。集成测试连接信息从
  环境变量 `OUTBOX_TEST_POSTGRES_DSN` 读取，示例使用占位值。

## 验证命令

在项目根执行：

```sh
gofmt -l .                      # 输出必须为空
go vet ./...
go build ./...
go test -count=1 ./...          # 单元 + 协议测试
go test -race -count=1 ./...    # 支持 CGO 的环境
# 真实 PostgreSQL 集成（隔离 schema，不触碰共享库）：
OUTBOX_TEST_POSTGRES_DSN="host=127.0.0.1 port=55439 user=outbox password=outbox_test_only dbname=outbox sslmode=disable" \
  go test -count=1 ./...
```

[project]: docs/PROJECT_ARCHITECTURE.md
