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
| ClickHouse Server | 本机实测 26.12.1.1533（M0）/ 26.12.1.1535（M4）（官方单二进制）；Compose 镜像建议 `clickhouse/clickhouse-server:26.11.7` | 见 `deployments/docker-compose.yml` |
| jsonschema/v6 | v6.0.2 | Draft 2020-12，用于工作流与节点配置校验（M1） |
| cobra | v1.10.1 | `etl` CLI（M1） |

查阅的官方资料：DuckDB 文档、[duckdb-go README](https://github.com/duckdb/duckdb-go)、[clickhouse-go README / TYPES.md](https://github.com/ClickHouse/clickhouse-go)、[ClickHouse 快速安装](https://clickhouse.com/docs/get-started/setup/self-managed/quick-install)。

## 里程碑

| 阶段 | 状态 | 任务 | 验收门槛 |
|------|------|------|----------|
| M0 | **已完成真实验证** | 驱动、CGO、CSV、Parquet、ClickHouse、DECIMAL、取消；两节点物化与故障注入 | 独立 PoC 跑通两条链路，提供实测报告 |
| M1 | **已完成真实验收** | 工作流、Registry、DAG、JSON Schema | `validate`、`nodes list/describe`；错误用例通过。报告见 [reports/m1.md](reports/m1.md) |
| M2 | **已完成真实验收** | Dataset、Session、Compiler、Executor、事件 | 逐节点执行、真实状态、失败定位。报告见 [reports/m2.md](reports/m2.md) |
| M3 | **已完成真实验收** | 基础节点、预览、产物及次数保留 | 单/双源运行，历史预览，N/M/K 清理。报告见 [reports/m3.md](reports/m3.md) |
| M4 | **已完成真实验收** | ClickHouse Sink、映射及写入报告 | 精度、行数、部分失败与禁止盲目重试。报告见 [reports/m4.md](reports/m4.md) |
| M5 | **已完成真实验收** | Excel、MySQL、分摊及扩展节点；并提前落地 MongoDB/飞书连接器 | 多输入多输出，金额守恒及异常输出。报告见 [reports/m5.md](reports/m5.md) |
| M6 | **已完成真实验收（2026-12-04 已补齐 S3 与 optimized/hybrid）** | 安全、恢复、引用保护、实测性能 | 恢复与清理保护测试，真实性能报告。对象存储与执行模式的后续补齐见 [persistence-and-modes.md](persistence-and-modes.md)。报告见 [reports/m6.md](reports/m6.md) |

## M0 完成后的建议（待批准）

1. 开始 M1：工作流 JSON 协议、DAG 校验、显式 Registry，不提前铺完整 `internal/` 空壳。
2. 将本 PoC 中已验证的会话、DECIMAL、有界批量写入与取消语义，作为 M2 Session / M4 Sink 的约束，而不是把 `cmd/poc` 直接升级成引擎。
3. Compose 与本机单二进制两种 ClickHouse 启动方式都应保留；集成测试继续通过环境变量注入地址和凭据。


## M1 完成后的说明

- CLI 入口是 `cmd/etl`，节点契约在 `internal/node` 与 `internal/builtin` 显式注册，工作流校验在 `internal/workflow`。
- 已注册节点定义带有中文名称、分类、端口与 UI hints，供 Studio 可视化表单使用；本阶段没有执行实现。
- `cmd/poc` 仍用于复现 M0，不要把它改造成完整引擎。
- 下一阶段是 M2（Dataset、Session、Compiler、Executor、事件）。optimized / hybrid 执行、检查点恢复、N/M/K 清理、ClickHouse Sink、Allocation、RustFS / S3 均未实施。

## M2 完成后的说明

- 执行入口是 `etl run` / `etl compile` / `etl runs inspect`。默认 debug，逐节点物化并写 `events.jsonl` 与 `report.json`。
- 官方基础节点仍无执行工厂；`etl run examples/sku_sales.json` 会明确失败，这是预期行为，直到 M3 实现这些节点。
- 下一阶段是 M3：基础节点、预览、产物及 N/M/K 保留。

## M3 完成后的说明

- 官方基础节点已可执行。`etl run examples/sku_sales.json` 与 `examples/sku_join.json` 已真实验收。
- `etl preview`、`etl runs preview`、`etl runs pin/unpin`、`etl artifacts prune` 已提供。
- 下一阶段是 M4：ClickHouse Sink 与写入语义。

## M4 完成后的说明

- `sink.clickhouse` 已可执行。`etl run examples/sku_sales_ch.json --connections examples/connections.example.json` 已在本机官方 ClickHouse 上真实验收。
- 工作流只引用连接 ID；凭据来自 `password_env`。每批 `Send` 成功后才确认行数；失败或确认不确定时不自动重试。
- 节点目录与 UI hints 已包含 ClickHouse 输出的中文表单提示，供后续 Studio 可视化配置；引擎本身仍是 CLI。
- 下一阶段是 M5：Excel、MySQL、Allocation 及扩展节点。

## M5 完成后的说明

- 官方扩展节点与用户要求的默认数据源目录已注册。`etl run examples/sku_json.json`、`examples/sku_excel.json`、`examples/sku_allocation.json` 已真实验收。
- 分摊使用整数最小货币单位与最大余数补偿，守恒与 rejected 端口已测试。
- MySQL、MongoDB 已在本机服务上真实验证。真实飞书云仍无凭据，仅本地 httptest 验证，云端集成不得标为已验证。
- 下一阶段是 M6：安全、对象存储、恢复与性能。

## M6 完成后的说明

- `etl resume` 与 `--parent-run/--from` 已真实验收：新 Run ID、父运行快照、配置哈希失效、ClickHouse 默认不重放、引用保护。
- 自定义 SQL 默认关闭。debug 模式 1 万 / 10 万 / 100 万行性能见 reports/m6-perf.json（真实计时）。
- 下一阶段在独立的 Studio 仓库，不再向本引擎仓库提前铺 Web 空壳。

## 明确未实施或未承诺

已于 2026-12-04 补齐并验收：optimized / hybrid 执行（会话内片段物化，不伪造节点指标）、S3 兼容对象存储（含本机 RustFS 往返）。

仍未实施或不得夸大：

- 跨 Sink 的全局事务 / 全局 exactly-once（规格禁止这样声称）
- 崩溃后的自动协调与自动恢复尚未提交节点产物
- ClickHouse 自动建表、自动重试
- 飞书云端集成（无云凭据；仅有本地 httptest）
- 10,000,000 行及以上性能未测
