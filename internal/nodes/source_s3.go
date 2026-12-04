package nodes

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
)

type s3Source struct{ spec node.NodeSpec }

func newS3Source(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &s3Source{spec: spec}, nil
}

func (o *s3Source) Category() string { return node.CategorySource }

func (o *s3Source) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Connection string `json:"connection"`
		Bucket     string `json:"bucket"`
		Key        string `json:"key"`
		Format     string `json:"format"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" || strings.TrimSpace(cfg.Key) == "" {
		return nil, fmt.Errorf("请选择对象存储连接并填写对象键")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "s3")
	if err != nil {
		return nil, err
	}
	bucket, err := s3Bucket(connCfg, cfg.Bucket)
	if err != nil {
		return nil, err
	}
	key := expandObjectKey(cfg.Key, env.RunID, o.spec.ID)
	format := strings.ToLower(strings.TrimSpace(cfg.Format))
	if format == "" {
		format = inferObjectFormat(key)
	}
	cli, err := openS3(connCfg)
	if err != nil {
		return nil, err
	}
	tmpDir := filepath.Join(os.TempDir(), "etl-s3-src", env.RunID, o.spec.ID)
	if err := os.MkdirAll(tmpDir, 0o750); err != nil {
		return nil, fmt.Errorf("创建对象下载目录失败：%w", err)
	}
	local := filepath.Join(tmpDir, filepath.Base(key))
	if filepath.Base(key) == "" || filepath.Base(key) == "." {
		local = filepath.Join(tmpDir, "object")
	}
	if err := cli.FGetObject(ctx, bucket, key, local, minioGetOptions()); err != nil {
		return nil, fmt.Errorf("下载对象 s3://%s/%s 失败（%s）：%w", bucket, key, connCfg.Redacted(), err)
	}
	quoted, err := quoteString(local)
	if err != nil {
		return nil, err
	}
	table := eng.TableName(o.spec.ID, "out")
	var sql string
	switch format {
	case "parquet":
		sql = "SELECT * FROM read_parquet(" + quoted + ")"
	case "csv":
		sql = "SELECT * FROM read_csv_auto(" + quoted + ", header=true)"
	case "json":
		sql = "SELECT * FROM read_json_auto(" + quoted + ")"
	default:
		return nil, fmt.Errorf("不支持的对象格式 %s，请使用 parquet、csv 或 json", format)
	}
	if err := env.Session.CreateTableAs(ctx, o.spec.ID, table, sql); err != nil {
		return nil, fmt.Errorf("读取对象 s3://%s/%s 失败：%w", bucket, key, err)
	}
	schema, err := env.Session.DescribeTable(ctx, o.spec.ID, table)
	if err != nil {
		return nil, err
	}
	return dataset.Outputs{"out": {
		ID:     o.spec.ID + ".out",
		Schema: schema,
		Reference: dataset.DataReference{
			Type: dataset.RefTable, SessionID: env.Session.ID(), Name: table,
		},
	}}, nil
}

func inferObjectFormat(key string) string {
	ext := strings.ToLower(filepath.Ext(key))
	switch ext {
	case ".parquet":
		return "parquet"
	case ".csv":
		return "csv"
	case ".json":
		return "json"
	default:
		return "parquet"
	}
}
