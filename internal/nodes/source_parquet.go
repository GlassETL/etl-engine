package nodes

import (
	"context"
	"fmt"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type parquetSource struct{ spec node.NodeSpec }

func newParquetSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &parquetSource{spec: spec}, nil
}

func (o *parquetSource) Category() string { return node.CategorySource }

func (o *parquetSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Path string `json:"path"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	abs, err := workflow.ResolveDataPath(cfg.Path, env.WorkflowDir, append([]string{env.WorkflowDir}, env.AllowedDirs...))
	if err != nil {
		return nil, err
	}
	quoted, err := quoteString(abs)
	if err != nil {
		return nil, err
	}
	table := eng.TableName(o.spec.ID, "out")
	if err := env.Session.CreateTableAs(ctx, o.spec.ID, table, "SELECT * FROM read_parquet("+quoted+")"); err != nil {
		return nil, fmt.Errorf("读取 Parquet 失败：%w", err)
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
