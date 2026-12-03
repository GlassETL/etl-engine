# M0 技术验证报告

- 当前里程碑：M0（技术验证）
- 规格：v0.2（2026-12-02）
- 报告时间：2026-12-03 16:43（Asia/Shanghai）
- 结论：**CSV→Parquet 与 CSV→ClickHouse 两条链路均在真实环境跑通**，专用连接、DECIMAL 往返、有界批量写入、取消与资源释放、两节点物化与故障注入均已实测通过。本阶段到此停止，不生成完整引擎框架。

## 完成功能

1. 使用官方 `duckdb-go/v2 v2.20001.0`（捆绑 DuckDB v2.0.1）读取带显式类型的 CSV，按 SKU 聚合后写出 ZSTD Parquet，再读回核对。
2. 使用官方 `clickhouse-go/v2 v2.52.0` 原生接口 `PrepareBatch` / `Flush` / `Send`，按 10,000 行或 16 MiB 有界批量写入 ClickHouse `Decimal(18, 4)`，并整表往返比较。
3. 验证 `database/sql.DB` 连接池与专用 `sql.Conn` 的差异：TEMP TABLE 仅在创建它的连接上可见。
4. 通过官方 `NewAppenderFromConn` 写入 `DECIMAL(18,4)`；`0.1+0.2+0.3` 精确等于 `0.6`；`1/3` 作为 `DECIMAL(18,8)` 的结果为 `0.33333333`，Parquet 往返一致。
5. 对长时间 `range()` 查询设置 200ms 超时并取消，随后同一会话仍可执行 `SELECT 1`。
6. 两节点顺序物化：节点 1 写出可发布的 Parquet；节点 2 向不存在的目录 `COPY` 失败，错误带 `node=sink.parquet op=copy_missing_dir`；关闭会话后，新的 DuckDB 实例仍能读节点 1 产物。

## 新增 / 修改文件

- `cmd/poc/main.go` 及同包实现、`cmd/poc/poc_test.go`
- `examples/data/orders.csv`
- `deployments/docker-compose.yml`
- `docs/development-plan.md`、`docs/poc-report.md`
- `AGENTS.md`、`README.md`、`.gitignore`
- `go.mod`、`go.sum`

未创建 `internal/`、`cmd/etl` 或其他引擎空壳。

## 架构调整及原因

规格草案与实际驱动有少量差异，按真实 API 调整并记录如下：

1. **DuckDB Appender 需要 `driver.Conn`，不能直接传 `*sql.Conn`。** 官方当前签名是 `NewAppenderFromConn(driverConn driver.Conn, schema, table string)`。PoC 通过 `sql.Conn.Raw` 取得底层连接。README 中部分示例仍写 `*sql.Conn`，以源码为准。
2. **Appender 的 DECIMAL 必须使用 `duckdb.Decimal{Width, Scale, Value *big.Int}`。** 传入十进制字符串会被误判并报 `cannot cast string to int64`。比较与 ClickHouse 往返使用 `shopspring/decimal`（clickhouse-go 官方 TYPES.md 映射）。
3. **打开 ClickHouse 时先连 `default` 库。** 将 `Auth.Database` 设为尚未创建的 `etl_poc` 时，本机 26.12.1.1533 在 `Ping` 阶段返回 `code: 81, Database etl_poc does not exist`。PoC 改为在 `default` 上建库，再用全限定表名写入。
4. **本机无 Docker CLI，但可用官方单二进制跑通 ClickHouse。** 未执行 `sudo clickhouse install`，也未改系统服务。仅安装了 CGO 所需的 `g++` / `libstdc++-14-dev`（箱子原先只有 `gcc` 与 `libstdc++6` 运行时，链接失败）。`deployments/docker-compose.yml` 仍提供可复现环境，镜像为 `clickhouse/clickhouse-server:26.11.7`，与本机实测的官方开发通道二进制 `26.12.1.1533` 不是同一个构建号。
5. **默认关闭空闲连接复用（`SetMaxIdleConns(0)`）。** 依据 duckdb-go 文档：关闭连接时连接池可能缓存连接，导致 TEMP TABLE 生命周期长于预期。

## 环境

| 项目 | 值 |
|------|----|
| OS | Linux 6.12.94+ x86_64（Debian trixie，glibc 2.41） |
| Go | go1.27.3 linux/amd64，`CGO_ENABLED=1` |
| gcc / g++ | 14.2.0 |
| duckdb-go | v2.20001.0（DuckDB v2.0.1，静态链接预编译库） |
| clickhouse-go | v2.52.0 |
| shopspring/decimal | v1.6.0 |
| ClickHouse Server | 26.12.1.1533（官方单二进制，`127.0.0.1:9000` / `8123`，用户 `default`，空密码仅用于本地 PoC，未写入仓库） |

## 构建命令和结果

```text
$ go fmt ./...
$ go vet ./...
# 退出码 0，无输出

$ go build -o tmp/poc ./cmd/poc
# 退出码 0
# 产物 tmp/poc，约 103 MiB（静态链接 DuckDB 及默认扩展，属预期）
```

首次链接曾失败：`/usr/bin/ld: cannot find -lstdc++`。安装 `g++`（带入 `libstdc++-14-dev`）后通过。这是工具链缺失，不是驱动缺陷。

## 测试命令和结果

```text
$ go test -count=1 -timeout 5m ./cmd/poc -v
=== RUN   TestCSVToParquet
--- PASS: TestCSVToParquet (0.05s)
=== RUN   TestDedicatedConnectionTempTable
--- PASS: TestDedicatedConnectionTempTable (0.02s)
=== RUN   TestAppenderDecimal
--- PASS: TestAppenderDecimal (0.02s)
=== RUN   TestDecimalDivisionParquet
--- PASS: TestDecimalDivisionParquet (0.02s)
=== RUN   TestCancelAndRelease
--- PASS: TestCancelAndRelease (0.22s)
=== RUN   TestTwoNodeMaterializeAndFault
--- PASS: TestTwoNodeMaterializeAndFault (0.06s)
=== RUN   TestClickHouseBoundedBatch
--- PASS: TestClickHouseBoundedBatch (0.13s)
=== RUN   TestOpErrorContext
--- PASS: TestOpErrorContext (0.00s)
PASS
ok  	github.com/GlassETL/etl-engine/cmd/poc	0.531s
```

以上为 2026-12-03 16:43（Asia/Shanghai）在同一台机器、已启动本机 ClickHouse 后的真实输出。未跳过任何测试，未使用 Mock 冒充集成成功。

完整 PoC 进程：

```text
$ ./tmp/poc -data examples/data/orders.csv -out tmp/poc-run
# 退出码 0；JSON 写入 tmp/poc-run/poc-report.json（本地产物，不入库）
```

## 实测结果

### CSV → Parquet

- 通过：是
- 耗时：14 ms
- 输出：`tmp/poc-run/artifacts/sales.parquet`，601 字节，5 行
- 聚合规则：`quantity > 0`，`SUM(unit_price * quantity)::DECIMAL(18,4)`，SKU 为 VARCHAR（保留前导零）
- 核对结果：

| sku | qty | amount |
|-----|-----|--------|
| 000111 | 2 | 0.3000 |
| 000123 | 3 | 59.9700 |
| 000222 | 3 | 99.9900 |
| 000333 | 100 | 1.0000 |
| 000456 | 4 | 40.0000 |

`000789`（数量为 0）与 `000555`（数量为 NULL）按 `quantity > 0` 被排除。`0.10+0.20=0.30`、`0.01*100=1.00` 均精确。

### CSV → ClickHouse

- 通过：是
- 服务端版本：26.12.1.1533
- 目标表：`etl_poc.m0_sku_sales`
- 写入 25,000 行（5 条样本结果扩展，用于跨过 10,000 行批次边界），确认行数 25,000，读回后逐行金额相等
- 写入耗时：76 ms；含建库建表与往返：96 ms
- 批次（全部 `confirmed`，无不确定批次，未自动重试）：

| id | rows | estimated_bytes | status |
|----|------|-----------------|--------|
| 1 | 10000 | 839990 | confirmed |
| 2 | 10000 | 840000 | confirmed |
| 3 | 5000 | 420000 | confirmed |

本跑次未模拟断连，因此“确认不确定的批次”代码路径已实现，但**没有在真实断连下触发**。见“已知问题与未验证事项”。

### 其他检查

| 检查 | 结果 | 耗时 | 说明 |
|------|------|------|------|
| dedicated_connection_temp_table | 通过 | 6 ms | TEMP TABLE 在专用连接可见，在池中第二条连接不可见 |
| appender_decimal | 通过 | 4 ms | `0.1+0.2+0.3 == 0.6` |
| decimal_division_parquet | 通过 | 4 ms | `1/3` → `0.33333333`，Parquet 往返相同 |
| cancel_and_release | 通过 | 201 ms | 取消 `range(100000000000)` 后短查询成功 |
| two_node_materialize_and_fault | 通过 | 53 ms | 节点 2 真实 IO Error；关闭会话后节点 1 Parquet 仍可读（5 行） |

节点 2 记录的真实错误：

```text
node=sink.parquet op=copy_missing_dir: IO Error: Cannot open file ".../sink_parquet/missing/out.parquet": No such file or directory
```

### 资源指标

进程 RSS 来自 `/proc/self/status` 的 `VmRSS`（字节）。未知指标保持 `null`。

| 指标 | 值 | 说明 |
|------|----|------|
| rss_at_start_bytes | 23224320（约 22.1 MiB） | PoC 进程启动后、打开会话前 |
| rss_at_end_bytes | 81334272（约 77.6 MiB） | 主会话关闭后 |
| cancel 前 rss | 75321344（约 71.8 MiB） | 长查询取消前 |
| 两节点检查后 rss | 85381120（约 81.4 MiB） | 含额外会话开销 |
| Go Heap | null | 本跑次未采集 `runtime.MemStats` |
| temp_dir_bytes | 0 | 主会话关闭后测量，DuckDB 临时目录无残留溢写文件。这是实测空目录，不是未知值 |
| 吞吐 / 更高阶 IO | null | M0 不做性能测试，不以本跑次 25,000 行耗时宣称吞吐基准 |

`memory_limit=2GB` 只是 DuckDB 会话设置，不是进程 RSS 上限。Go Heap 也不能代表 C++ 内存。本报告不承诺硬性内存上限。

## 已知问题与未验证事项

1. **ClickHouse 断连 / 批次确认不确定的集成尚未实测。** 有界写入会在 `Flush`/`Send` 失败时把批次标为 `uncertain` 且 `retry_recommended=false`，但本环境未注入网络中断。完整语义留待 M4。
2. **Compose 镜像与本机二进制版本不完全相同。** 本机为官方快速安装通道的 `26.12.1.1533`；`deployments/docker-compose.yml` 钉的是已发布镜像 `clickhouse/clickhouse-server:26.11.7`。本箱子没有 Docker CLI（主机上虽侦听了 `127.0.0.1:2375` 的 Docker Engine，为避免改动共享环境未安装 CLI、也未拉镜像）。用 Compose 复现时需自行核对。
3. **未验证 S3 / RustFS、跨 Parquet 与 ClickHouse 的全局事务、exactly-once。** 规格明确这些不是 M0 范围，也不存在全局事务。
4. **取消路径在本跑次中由 `context.DeadlineExceeded` 触发，未覆盖调用方主动 `cancel()` 与 ClickHouse 查询取消。**
5. **DuckDB `memory_limit` 不能约束 Go 堆或整个进程 RSS**；未来隔离需进程或容器方案（规格已说明）。

没有把上述未验证项标为通过。

## 下一阶段任务

等待批准后开始 **M1**：工作流 JSON 协议、显式 Registry、DAG / JSON Schema 校验，交付 `validate` 与 `nodes list/describe`。不要在未批准前生成完整 `internal/` 框架，也不要把 M0 的 `cmd/poc` 直接改造成引擎。
