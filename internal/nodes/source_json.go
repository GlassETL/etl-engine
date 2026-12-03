package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type jsonSource struct{ spec node.NodeSpec }

func newJSONSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &jsonSource{spec: spec}, nil
}

func (o *jsonSource) Category() string { return node.CategorySource }

func (o *jsonSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Path    string `json:"path"`
		Format  string `json:"format"`
		Columns []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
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
	var opts []string
	switch strings.ToLower(cfg.Format) {
	case "", "auto":
	case "array", "ndjson", "newline_delimited":
		opts = append(opts, "format = 'auto'")
	default:
		return nil, fmt.Errorf("不支持的 JSON 格式 %s", cfg.Format)
	}
	if len(cfg.Columns) > 0 {
		var pairs []string
		for _, c := range cfg.Columns {
			name, err := quoteString(c.Name)
			if err != nil {
				return nil, err
			}
			typ, err := eng.SanitizeType(c.Type)
			if err != nil {
				return nil, fmt.Errorf("字段 %s：%w", c.Name, err)
			}
			typQ, err := quoteString(typ)
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, name+": "+typQ)
		}
		opts = append(opts, "columns = {"+strings.Join(pairs, ", ")+"}")
	}
	fn := "read_json_auto"
	query := "SELECT * FROM " + fn + "(" + quoted
	if len(opts) > 0 {
		query += ", " + strings.Join(opts, ", ")
	}
	query += ")"
	table := eng.TableName(o.spec.ID, "out")
	if err := env.Session.CreateTableAs(ctx, o.spec.ID, table, query); err != nil {
		return nil, fmt.Errorf("读取 JSON 失败：%w", err)
	}
	return outputsFromTable(ctx, env, o.spec.ID, "out", table)
}
