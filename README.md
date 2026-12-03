# etl-engine

GlassETL 的独立 CLI 执行内核（规格 v0.2）。Go 负责工作流与连接器，DuckDB 负责计算，ClickHouse 负责最终分析存储，Parquet 负责可持久化交换。

**当前状态：M0–M6 已通过。可用分摊、JSON/Excel 示例，以及 `etl resume` 从检查点恢复。自定义 SQL 默认关闭（`--allow-sql`）。RustFS/S3 与 optimized/hybrid 尚未实施。**

## 已完成的里程碑

- **M0**：CSV → DuckDB 聚合 → Parquet / ClickHouse 的独立 PoC，见 [docs/poc-report.md](docs/poc-report.md)
- **M1**：工作流 JSON、显式 Registry、DAG 与 JSON Schema 校验；`etl validate`、`etl nodes list`、`etl nodes describe`。见 [docs/reports/m1.md](docs/reports/m1.md)
- **M2**：Dataset、DuckDB Session、Compiler、Executor、`events.jsonl` 可重读、取消与 blocked/skipped。见 [docs/reports/m2.md](docs/reports/m2.md)
- **M3**：基础节点、编辑/历史预览、产物清单与 N/M/K 清理。见 [docs/reports/m3.md](docs/reports/m3.md)
- **M4**：`sink.clickhouse`、列映射、有界批次写入报告。见 [docs/reports/m4.md](docs/reports/m4.md)
- **M5**：Excel/JSON/MySQL/MongoDB/飞书源，分摊与扩展变换，`sink.csv`。见 [docs/reports/m5.md](docs/reports/m5.md)
- **M6**：检查点恢复、SQL 默认关闭、引用保护与实测性能。见 [docs/reports/m6.md](docs/reports/m6.md)

开发顺序见 [docs/development-plan.md](docs/development-plan.md)。

## 要求

- Go 1.27+，`CGO_ENABLED=1`
- `gcc` 与 `g++`（链接 DuckDB 需要 `libstdc++`）
- 可选：本机 ClickHouse（官方单二进制）或 Docker Compose（仅 M0 PoC / 后续 Sink 集成需要）

锁定版本：

- `github.com/duckdb/duckdb-go/v2 v2.20001.0`（DuckDB v2.0.1）
- `github.com/ClickHouse/clickhouse-go/v2 v2.52.0`
- `github.com/santhosh-tekuri/jsonschema/v6 v6.0.2`
- `github.com/spf13/cobra v1.10.1`
- `github.com/xuri/excelize/v2 v2.10.0`
- `github.com/go-sql-driver/mysql v1.9.3`
- `go.mongodb.org/mongo-driver/v2 v2.10.1`

## M1：校验工作流与查看节点目录

```bash
go fmt ./...
go vet ./...
go test -count=1 -timeout 5m ./...
go build -o tmp/etl ./cmd/etl

./tmp/etl version
./tmp/etl nodes list
./tmp/etl nodes describe transform.join
./tmp/etl nodes describe transform.filter --json
./tmp/etl validate examples/sku_sales.json
```

`validate` 不连接业务数据源，也不检查源文件是否存在。相对路径以工作流文件所在目录为基准，默认不允许逃到该目录之外。若数据在其他受控目录，使用 `--allowed-dir`。

节点目录包含中文名称、分类、端口、配置 Schema 和 UI hints，供后续 Studio 可视化表单使用（连接选择、字段映射、中文标签与示例）。不要要求业务人员在默认路径手写 SQL / JSON / YAML；受控编辑器只作为高级入口。M5 扩展节点与用户要求的默认数据源（MySQL、MongoDB、飞书多维表格/电子表格、CSV、Excel、Parquet、JSON）已注册。MySQL/MongoDB/真实飞书云在无服务或无凭据时不得标为集成成功。

## M2：编译与执行

```bash
./tmp/etl compile examples/sku_sales.json
./tmp/etl run examples/sku_sales.json --workspace workspace
./tmp/etl runs inspect <run-id> --workspace workspace --workflow sku_sales --events
```

`compile` 生成计划但不执行 Sink。若节点还没有执行实现，命令会列出这些节点并以非 0 退出，不能把计划生成当成运行成功。

`run` 仅支持 `debug` 模式：按拓扑逐节点真实执行，写入 `workspace/artifacts/workflows/<workflow_id>/runs/<run_id>/` 下的 `events.jsonl`、`report.json`、`manifest.json` 与节点 Parquet。

```bash
./tmp/etl run examples/sku_sales.json --workspace workspace
./tmp/etl preview examples/sku_sales.json --node sales --port out --limit 10
./tmp/etl runs preview <run-id> --workspace workspace --workflow sku_sales --node sales --port out
./tmp/etl runs pin <run-id> --workspace workspace --workflow sku_sales
./tmp/etl artifacts prune --dry-run --workspace workspace --workflow sku_sales --workflow-file examples/sku_sales.json
```

## M4：写入 ClickHouse

先在 ClickHouse 中预先创建目标库表，再准备一份只含 `password_env` 的连接文件（可参考 `examples/connections.example.json`，不要提交明文密码）。

```bash
export CH_PASSWORD=    # 本地 default 空密码仅用于 PoC
./tmp/etl connections test warehouse --connections examples/connections.example.json
./tmp/etl run examples/sku_sales_ch.json --workspace workspace --connections examples/connections.example.json
```

工作流只引用连接 ID。写入失败或批次确认不确定时不会自动重试，也不会声称 exactly-once。上游计算产物会保留。



## 运行 M0 PoC

```bash
go build -o tmp/poc ./cmd/poc

# 若本机 127.0.0.1:9000 已有 ClickHouse：
./tmp/poc -data examples/data/orders.csv -out tmp/poc-run
```

ClickHouse 地址与用户可通过 `-clickhouse-addr`、`-clickhouse-user`、`-clickhouse-database` 或环境变量 `ETL_CLICKHOUSE_ADDR`、`ETL_CLICKHOUSE_USER`、`ETL_CLICKHOUSE_DATABASE` 配置。密码只从 `CH_PASSWORD` 或 `ETL_CLICKHOUSE_PASSWORD` 读取，不会写入仓库或报告。

无 ClickHouse 时，Parquet 与会话检查仍会执行；ClickHouse 链路在报告中标为未验证，可用 `--skip-clickhouse` 显式跳过。

### 启动 ClickHouse

方式 A：官方单二进制（无需 Docker、无需 root）

```bash
curl https://clickhouse.com/ | CLICKHOUSE_ONLY=1 sh
mkdir -p .local/ch-run && cd .local/ch-run
/path/to/clickhouse server -- --listen_host=127.0.0.1
```

默认用户 `default`，本地空密码仅用于 PoC。数据目录位于当前工作目录，不要把 `.local/` 提交到 Git。本仓库 M0 实测版本为 `26.12.1.1533`；M4 本机实测为 `26.12.1.1535`。

方式 B：Docker Compose

```bash
docker compose -f deployments/docker-compose.yml up -d
```

镜像 pinned 为 `clickhouse/clickhouse-server:26.11.7`，仅监听 `127.0.0.1`。凭据用环境变量注入。本环境的 Compose 本身标为未验证。

## M5：JSON、Excel 与分摊

```bash
./tmp/etl run examples/sku_json.json --workspace workspace
./tmp/etl run examples/sku_excel.json --workspace workspace
./tmp/etl run examples/sku_allocation.json --workspace workspace
```

`transform.sql` 是高级入口，SQL 中使用 `input` 引用上游，且必须是单条只读查询。业务人员请优先使用过滤、汇总、分摊等表单节点。

MySQL / MongoDB / 飞书请在 `examples/connections.example.json` 中配置连接 ID，凭据只放环境变量，然后使用 `etl connections test`。本仓库不提供真实云凭据。

## M6：恢复

```bash
./tmp/etl run examples/sku_allocation.json --workspace workspace
./tmp/etl resume <run-id> --from alloc --workflow-file examples/sku_allocation.json --workspace workspace
# 或：./tmp/etl run examples/sku_allocation.json --workspace workspace --parent-run <run-id> --from alloc
```

自定义 SQL 默认关闭：`./tmp/etl run workflow.json --allow-sql`。恢复范围包含 ClickHouse 时默认拒绝自动重放。

## 下一步

Studio 可视化产品（独立仓库）。引擎侧不要把未实施的 RustFS/S3 或 optimized/hybrid 标为已完成。
