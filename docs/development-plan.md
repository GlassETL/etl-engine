# 开发计划

依据规格 v0.2（2026-12-02）。默认执行模式为 debug：逐节点真实物化与可观测性优先。后续里程碑须按批准顺序实施。

## 依赖锁定（M0）

| 组件 | 版本 | 说明 |
|------|------|------|
| Go | 1.27.3 linux/amd64 | CGO 必须开启 |
| gcc / g++ | 14.2.0 | duckdb-go 默认静态链接预编译 DuckDB，Linux 仍依赖 glibc 与 libstdc++ |
| duckdb-go | v2.20001.0 | 官方模块 `github.com/duckdb/duckdb-go/v2`，捆绑 DuckDB v2.0.1 |
| clickhouse-go | v2.52.0 | 官方模块 `github.com/ClickHouse/clickhouse-go/v2`，原生协议 + `PrepareBatch` |
| shopspring/decimal | v1.6.0 | ClickHouse `Decimal` 的官方映射类型，也用于精确比较 |
| ClickHouse Server | 本机实测 26.12.1.1533（官方单二进制）；Compose 镜像建议 `clickhouse/clickhouse-server:26.11.7` | 见 `deployments/docker-compose.yml` |

查阅的官方资料：DuckDB 文档、[duckdb-go README](https://github.com/duckdb/duckdb-go)、[clickhouse-go README / TYPES.md](https://github.com/ClickHouse/clickhouse-go)、[ClickHouse 快速安装](https://clickhouse.com/docs/get-started/setup/self-managed/quick-install)。

## 里程碑

| 阶段 | 状态 | 任务 | 验收门槛 |
|------|------|------|----------|
| M0 | **已完成真实验证** | 驱动、CGO、CSV、Parquet、ClickHouse、DECIMAL、取消；两节点物化与故障注入 | 独立 PoC 跑通两条链路，提供实测报告 |
| M1 | 未开始 | 工作流、Registry、DAG、JSON Schema | `validate`、`nodes list/describe`；错误用例通过 |
| M2 | 未开始 | Dataset、Session、Compiler、Executor、事件 | 逐节点执行、真实状态、失败定位 |
| M3 | 未开始 | 基础节点、预览、产物及次数保留 | 单/双源运行，历史预览，N/M/K 清理 |
| M4 | 未开始 | ClickHouse Sink、映射及写入报告 | 精度、行数、失败与重试语义验证 |
| M5 | 未开始 | Excel、MySQL、分摊及扩展节点 | 多输入多输出，金额守恒及异常输出 |
| M6 | 未开始 | 安全、S3、恢复、混合优化、性能 | 恢复与清理保护测试，真实性能报告 |

## M0 完成后的建议（待批准）

1. 开始 M1：工作流 JSON 协议、DAG 校验、显式 Registry，不提前铺完整 `internal/` 空壳。
2. 将本 PoC 中已验证的会话、DECIMAL、有界批量写入与取消语义，作为 M2 Session / M4 Sink 的约束，而不是把 `cmd/poc` 直接升级成引擎。
3. Compose 与本机单二进制两种 ClickHouse 启动方式都应保留；集成测试继续通过环境变量注入地址和凭据。

## 明确未实施

优化模式（optimized / hybrid）、检查点恢复、产物保留 N/M/K、RustFS / S3、Allocation 分摊节点、完整 CLI（`etl run` 等）均未实施，不得视为已交付。
