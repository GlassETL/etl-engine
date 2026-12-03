# etl-engine 协作约定

本仓库是 GlassETL 的独立 CLI 执行内核。规格为 v0.2（2026-12-02）。当前只完成 M0 技术验证；未获下一阶段指令前，不要生成完整引擎框架，也不要提前创建空的 `internal/` 包。

## 范围

- 先验证，再构建。完成当前里程碑的真实验证报告后停止，等待批准。
- 不实现 Web、Vue Flow、权限、多租户、定时调度、消息队列、CDC、分布式计算、动态插件、多引擎适配。
- 不得将尚未实现的优化、恢复或归档能力标记为已完成。

## 工程规范

- 中文文档、英文代码标识。
- 只创建当前阶段所需目录。禁止空壳实现、全局可变 Session、无明确职责的 `common/utils` 包、隐式 `init` 注册及循环依赖。
- 标准库优先；依赖必须锁定。外部 I/O 接收 `context.Context`。所有错误附带节点及操作上下文。
- `database/sql.DB` 是连接池，不能当成单一连接。临时表、Appender 与查询必须使用专用连接，并正确关闭 Rows、Appender、事务和连接。
- 财务金额使用 DECIMAL / 十进制类型，禁止用 `float64` 计算或比较财务结果。
- 工作流只引用连接 ID。凭据由环境变量注入，不写日志或 Git。

## 验证原则

- 以真实 API 和测试结果为准。设计草案与实际依赖冲突时，记录变更理由。
- 严禁虚构接口、跳过失败测试、用 TODO 冒充交付、擅自扩大范围或提交敏感凭据。
- 不得伪造性能数据，也不得把未执行的测试标为通过。未知指标为 `null`，不填 `0`。
- 若环境缺失（例如无法运行 ClickHouse）：提供可复现步骤，在报告中标为未验证，不得用 Mock 替代集成成功。

## 命令

先执行 `go fmt ./...`、`go vet ./...`、`go test ./...`、`go build ./cmd/poc`（后续里程碑再构建 `./cmd/etl`），再跑集成 PoC。

## 当前依赖（M0 锁定）

- Go 1.27.3，CGO 必需；链接 DuckDB 需要 C/C++ 工具链（`gcc`/`g++`、`libstdc++`）。
- `github.com/duckdb/duckdb-go/v2 v2.20001.0`（捆绑 DuckDB v2.0.1）
- `github.com/ClickHouse/clickhouse-go/v2 v2.52.0`
- `github.com/shopspring/decimal v1.6.0`

官方资料：

- DuckDB：https://duckdb.org/docs/
- duckdb-go：https://github.com/duckdb/duckdb-go
- clickhouse-go：https://github.com/ClickHouse/clickhouse-go
- Parquet：https://parquet.apache.org/
