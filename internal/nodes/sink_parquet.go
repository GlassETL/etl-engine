package nodes

import (
	"context"
	"fmt"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type parquetSink struct{ spec node.NodeSpec }

func newParquetSink(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &parquetSink{spec: spec}, nil
}

func (o *parquetSink) Category() string { return node.CategorySink }

func (o *parquetSink) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg struct {
		Path        string `json:"path"`
		Compression string `json:"compression"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Compression == "" {
		cfg.Compression = "zstd"
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	abs, err := workflow.ResolveDataPath(cfg.Path, env.WorkflowDir, append([]string{env.WorkflowDir}, env.AllowedDirs...))
	if err != nil {
		return nil, err
	}
	if err := env.Session.CopyToParquet(ctx, o.spec.ID, in.Reference.Name, abs, cfg.Compression); err != nil {
		return nil, fmt.Errorf("写入 Parquet 失败：%w", err)
	}
	n, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
	if err != nil {
		return nil, err
	}
	return &node.WriteResult{RowCount: n, URI: abs}, nil
}
