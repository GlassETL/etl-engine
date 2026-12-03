# etl-engine

GlassETL 的独立 CLI 执行内核（规格 v0.2）。Go 负责工作流与连接器，DuckDB 负责计算，ClickHouse 负责最终分析存储，Parquet 负责可持久化交换。

**当前状态：M0 技术验证已在真实环境通过。本仓库还不是完整引擎，没有 `cmd/etl`，也没有 `internal/` 框架。**

## M0 验证了什么

- CSV → DuckDB 聚合 → Parquet（ZSTD），SKU 前导零与 `DECIMAL(18,4)` 往返一致
- CSV → DuckDB 聚合 → ClickHouse 有界批量写入（官方 `PrepareBatch`，10,000 行或 16 MiB）
- 专用连接与 TEMP TABLE 作用域
- DuckDB Appender 写入 DECIMAL；`0.1 + 0.2 + 0.3 = 0.6`；`1/3` 作为 `DECIMAL(18,8)` 经 Parquet 往返
- 查询取消与连接回收
- 两节点顺序真实物化；第二节点注入真实 I/O 失败；关闭会话后第一节点 Parquet 仍可被新实例读取

详细命令、版本与实测指标见 [docs/poc-report.md](docs/poc-report.md)。开发顺序见 [docs/development-plan.md](docs/development-plan.md)。

## 要求

- Go 1.27+，`CGO_ENABLED=1`
- `gcc` 与 `g++`（链接 DuckDB 需要 `libstdc++`）
- 可选：本机 ClickHouse（官方单二进制）或 Docker Compose

锁定版本：

- `github.com/duckdb/duckdb-go/v2 v2.20001.0`（DuckDB v2.0.1）
- `github.com/ClickHouse/clickhouse-go/v2 v2.52.0`

## 运行 PoC

```bash
go fmt ./...
go vet ./...
go test -count=1 -timeout 5m ./...
go build -o tmp/poc ./cmd/poc

# 若本机 127.0.0.1:9000 已有 ClickHouse：
./tmp/poc -data examples/data/orders.csv -out tmp/poc-run
```

ClickHouse 地址与用户可通过 `-clickhouse-addr`、`-clickhouse-user`、`-clickhouse-database` 或环境变量 `ETL_CLICKHOUSE_ADDR`、`ETL_CLICKHOUSE_USER`、`ETL_CLICKHOUSE_DATABASE` 配置。密码只从 `CH_PASSWORD` 或 `ETL_CLICKHOUSE_PASSWORD` 读取，不会写入仓库或报告。

无 ClickHouse 时，Parquet 与会话检查仍会执行；ClickHouse 链路在报告中标为未验证，可用 `--skip-clickhouse` 显式跳过。

## 启动 ClickHouse

### 方式 A：官方单二进制（无需 Docker、无需 root）

```bash
curl https://clickhouse.com/ | CLICKHOUSE_ONLY=1 sh
mkdir -p .local/ch-run && cd .local/ch-run
/path/to/clickhouse server -- --listen_host=127.0.0.1
```

默认用户 `default`，本地空密码仅用于 PoC。数据目录位于当前工作目录，不要把 `.local/` 提交到 Git。本仓库 M0 实测版本为 `26.12.1.1533`（官方 `builds.clickhouse.com` 单二进制）。

### 方式 B：Docker Compose

```bash
docker compose -f deployments/docker-compose.yml up -d
```

镜像 pinned 为 `clickhouse/clickhouse-server:26.11.7`，仅监听 `127.0.0.1`。凭据用环境变量注入。

## 下一步

等待 M1 指令：工作流协议、Registry 与 DAG 校验。不要在本阶段继续生成完整引擎代码。
