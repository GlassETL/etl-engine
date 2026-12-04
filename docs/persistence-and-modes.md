# 持久化路径与执行模式

日期：2026-12-04（Asia/Shanghai）

本文记录对规格 v0.2 的产品口径澄清，以及已实现行为。它不修改已发布的工作流协议字段含义；新增字段均为可选、向后兼容。

## 产品口径

ClickHouse 只是一种可选的持久化路径，不是默认、必选或唯一落库方式。下列路径彼此一等：

| 路径 | 节点或能力 | 本机验证 |
| --- | --- | --- |
| 本地 Parquet | `sink.parquet` / `source.parquet` | 是（示例工作流与往返烟测） |
| 本地 CSV | `sink.csv` / `source.csv` | 是 |
| 数据集发布 | Studio 将成功运行产物做成版本化数据集 | 是（Studio M13 验收与自测） |
| S3 兼容对象存储（RustFS 等） | `sink.s3` / `source.s3`，连接类型 `s3` 或 `rustfs` | 是（本机 `rustfs/rustfs` 容器，127.0.0.1:19000） |
| ClickHouse | `sink.clickhouse` | 是（可选路径；本机 127.0.0.1:9000） |

没有 ClickHouse 时，其它路径仍可独立成功，不得把持久化整体标为失败。

跨这些路径不存在全局事务。规格明确禁止声称「ClickHouse 与 Parquet 之间有全局事务」。

## 对象存储

- 连接只引用 ID；密钥只能写在 `access_key_env` / `secret_key_env`，禁止明文写入连接文件。
- `sink.s3` 先把结果写到本地临时文件（Parquet/CSV 本身已是临时文件再重命名），再上传到 `{key}.part`，成功后复制到目标键并删除暂存对象。
- 对象键支持 `{run_id}`、`{node_id}`，形成不可变运行路径。同一键的完整重传是对象级幂等覆盖。
- 默认 path-style，便于 RustFS 等兼容实现。

## 执行模式

| 模式 | 行为 |
| --- | --- |
| `debug`（默认） | 按拓扑逐节点执行，默认每个输出端口写入 Parquet。 |
| `optimized` | 同一会话内执行；仅在外部 I/O、多输出（分摊）、Sink 输入或 `execution.materialize_nodes` 指定的节点保留 Parquet。 |
| `hybrid` | 在 optimized 基础上，对扇出节点也强制物化。 |

新增可选字段 `execution.materialize_nodes`（节点 ID 数组）。旧工作流可省略；旧引擎如果收到该字段会因 schema 校验失败——只在需要强制物化时使用。节点报告带 `segment_id`。未独立物化的中间节点不伪造行数文件；若某端口没有保留 Parquet，历史预览应明确失败，不得重跑实时源冒充。

`lazy` 物化策略在 debug 下仅保留边界产物；与 optimized 的跳过中间文件一致。

## 幂等与 exactly-once

不做跨 Sink 的 exactly-once 承诺。

- 本地文件：写 `.tmp` 再原子重命名。
- 对象存储：暂存键发布后再切换到目标键。
- ClickHouse：默认 `write_mode=append`（兼容已有行为）。可选 `write_mode=idempotent` 且配置了 `include_run_id_column` 时，若本运行编号的已有行数与本次输入一致则跳过写入；行数不一致则拒绝自动清理，要求人工确认。恢复时仍默认不自动重放已确认的 ClickHouse 写入。

## 兼容策略

- 未改已有节点的必填字段与默认 `debug` 行为。
- `write_mode`、`materialize_nodes`、`source.s3` / `sink.s3`、连接类型 `s3`/`rustfs` 均为新增可选能力。
