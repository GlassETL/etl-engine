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

type csvSource struct{ spec node.NodeSpec }

func newCSVSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &csvSource{spec: spec}, nil
}

func (o *csvSource) Category() string { return node.CategorySource }

func (o *csvSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Path      string `json:"path"`
		Header    *bool  `json:"header"`
		Delimiter string `json:"delimiter"`
		Encoding  string `json:"encoding"`
		Columns   []struct {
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
	header := true
	if cfg.Header != nil {
		header = *cfg.Header
	}
	delim := ","
	if cfg.Delimiter != "" {
		delim = cfg.Delimiter
	}
	quotedPath, err := quoteString(abs)
	if err != nil {
		return nil, err
	}
	var opts []string
	opts = append(opts, "header = "+boolSQL(header))
	qd, err := quoteString(delim)
	if err != nil {
		return nil, err
	}
	opts = append(opts, "delim = "+qd)
	if cfg.Encoding != "" && !strings.EqualFold(cfg.Encoding, "utf-8") {
		enc, err := quoteString(cfg.Encoding)
		if err != nil {
			return nil, err
		}
		opts = append(opts, "encoding = "+enc)
	}
	if len(cfg.Columns) > 0 {
		var pairs []string
		for _, c := range cfg.Columns {
			name, err := quoteString(c.Name)
			if err != nil {
				return nil, err
			}
			typ, err := quoteString(c.Type)
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, name+": "+typ)
		}
		opts = append(opts, "columns = {"+strings.Join(pairs, ", ")+"}")
	}
	query := "SELECT * FROM read_csv(" + quotedPath + ", " + strings.Join(opts, ", ") + ")"
	table := eng.TableName(o.spec.ID, "out")
	if err := env.Session.CreateTableAs(ctx, o.spec.ID, table, query); err != nil {
		return nil, fmt.Errorf("读取 CSV 失败：%w", err)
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

func boolSQL(v bool) string {
	if v {
		return "true"
	}
	return "false"
}
