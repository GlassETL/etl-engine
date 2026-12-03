# etl-engine

GlassETL 的独立 CLI 执行内核（规格 v0.2）。Go 负责工作流与连接器，DuckDB 负责计算，ClickHouse 负责最终分析存储，Parquet 负责可持久化交换。

**当前状态：M0 技术验证与 M1 工作流协议 / Registry / DAG 校验已通过。本仓库还不是完整执行引擎：没有 Session、Executor 或 `etl run`。**

## 已完成的里程碑

- **M0**：CSV → DuckDB 聚合 → Parquet / ClickHouse 的独立 PoC，见 [docs/poc-report.md](docs/poc-report.md)
- **M1**：工作流 JSON、显式 Registry、DAG 与 JSON Schema 校验；`etl validate`、`etl nodes list`、`etl nodes describe`。见 [docs/reports/m1.md](docs/reports/m1.md)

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

节点目录包含中文名称、分类、端口、配置 Schema 和 UI hints，供后续 Studio 可视化表单使用。M4/M5 节点尚未注册。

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

默认用户 `default`，本地空密码仅用于 PoC。数据目录位于当前工作目录，不要把 `.local/` 提交到 Git。本仓库 M0 实测版本为 `26.12.1.1533`。

方式 B：Docker Compose

```bash
docker compose -f deployments/docker-compose.yml up -d
```

镜像 pinned 为 `clickhouse/clickhouse-server:26.11.7`，仅监听 `127.0.0.1`。凭据用环境变量注入。本环境的 Compose 本身标为未验证。

## 下一步

M2：Dataset、Session、Compiler、Executor 与执行事件。不要提前生成后续里程碑的空壳实现。
