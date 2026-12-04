# etl-engine

GlassETL 的独立 CLI 执行内核（规格 v0.2）。Go 负责工作流与连接器，DuckDB 负责计算。持久化是多路径并列的一等能力：本地 Parquet / CSV、S3 兼容对象存储（如 RustFS）、以及可选的 ClickHouse。ClickHouse 只是其中一种落库路径，不是默认、必选或唯一目的地。

**当前状态：M0–M6 已通过，并补齐对象存储与 optimized/hybrid。可用分摊、JSON/Excel/MySQL/MongoDB 示例，以及 `etl resume` 从检查点恢复。自定义 SQL 默认关闭（`--allow-sql`）。exactly-once 不承诺跨 Sink 全局事务；文件与对象存储使用暂存后发布，ClickHouse 可按运行编号做本表幂等跳过。**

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
- 可选：本机或 Compose 的 ClickHouse（仅在选择该输出路径时需要）；可选：S3 兼容对象存储（如 RustFS）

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

## 持久化路径

主路径不依赖 ClickHouse。下面几条都可以独立作为输出，彼此平等：

- 本地 `sink.parquet` / `sink.csv`（先写临时文件再原子重命名）
- 数据集发布（Studio 将成功运行的产物做成版本化数据集）
- `sink.s3`：写入 S3 兼容对象存储（RustFS / 其他 path-style 端点），先上传 `.part` 再发布到目标键
- `sink.clickhouse`：可选分析库，目标表须预先创建；默认追加，`write_mode=idempotent` 时按 `include_run_id_column` 跳过已完整写入的同一运行

跨这些路径不存在全局事务，也不把 ReplacingMergeTree 或对象覆盖当成跨系统 exactly-once。

```bash
./tmp/etl run examples/sku_sales.json --workspace workspace
./tmp/etl run examples/sku_allocation.json --workspace workspace
# 可选：ClickHouse
./tmp/etl run examples/sku_sales_ch.json --workspace workspace --connections examples/connections.example.json
# 可选：对象存储（需本地 RustFS 或兼容端点，凭据用环境变量）
# ./tmp/etl run a-workflow-with-sink-s3.json --workspace workspace --connections examples/connections.example.json
```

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

`execution.mode` 支持 `debug`（默认，逐节点物化）、`optimized` 与 `hybrid`。后两种在会话内执行，只在外部 I/O、多输出、Sink 输入或 `execution.materialize_nodes` 指定的节点保留 Parquet；不会伪造未独立执行的节点指标。节点会标记 `segment_id`。

## 下一步

Studio 可视化产品（独立仓库）。不要把跨 Sink 的全局 exactly-once 标为已完成。
