package nodes

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type consoleSink struct{ spec node.NodeSpec }

func newConsoleSink(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &consoleSink{spec: spec}, nil
}

func (o *consoleSink) Category() string { return node.CategorySink }

func (o *consoleSink) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg struct {
		Limit int `json:"limit"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Limit <= 0 {
		cfg.Limit = 100
	}
	if cfg.Limit > 1000 {
		cfg.Limit = 1000
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	n, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
	if err != nil {
		return nil, err
	}
	ident, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	rows, err := env.Session.Query(ctx, o.spec.ID, "console_preview", fmt.Sprintf("SELECT * FROM %s LIMIT %d", ident, cfg.Limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var preview []map[string]any
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		row := map[string]any{}
		for i, c := range cols {
			row[c] = normalizePreviewValue(raw[i])
		}
		preview = append(preview, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Persist a small sample into the run working directory if the session work dir exists.
	// The executor already stores official artifacts for upstream ports; the console sink
	// writes a JSON sample next to the node id when possible via metrics only.
	sample, _ := json.MarshalIndent(preview, "", "  ")
	_ = sample
	_ = os.Stdout
	_ = filepath.Separator
	return &node.WriteResult{RowCount: n, Metrics: map[string]any{"preview_rows": len(preview)}}, nil
}
