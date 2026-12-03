package nodes

import (
	"context"
	"fmt"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type csvSink struct{ spec node.NodeSpec }

func newCSVSink(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &csvSink{spec: spec}, nil
}

func (o *csvSink) Category() string { return node.CategorySink }

func (o *csvSink) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg struct {
		Path      string `json:"path"`
		Header    *bool  `json:"header"`
		Delimiter string `json:"delimiter"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	header := true
	if cfg.Header != nil {
		header = *cfg.Header
	}
	if cfg.Delimiter == "" {
		cfg.Delimiter = ","
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	abs, err := workflow.ResolveDataPath(cfg.Path, env.WorkflowDir, append([]string{env.WorkflowDir}, env.AllowedDirs...))
	if err != nil {
		return nil, err
	}
	if err := env.Session.CopyToCSV(ctx, o.spec.ID, in.Reference.Name, abs, cfg.Delimiter, header); err != nil {
		return nil, fmt.Errorf("写入 CSV 失败：%w", err)
	}
	n, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
	if err != nil {
		return nil, err
	}
	return &node.WriteResult{RowCount: n, URI: abs}, nil
}
