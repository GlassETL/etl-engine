package nodes

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type selectOp struct{ spec node.NodeSpec }

func newSelect(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &selectOp{spec: spec}, nil
}

func (o *selectOp) Category() string { return node.CategoryTransform }

func (o *selectOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Columns []any `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Columns) == 0 {
		return nil, fmt.Errorf("请至少选择一列")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	var parts []string
	for _, col := range cfg.Columns {
		switch v := col.(type) {
		case string:
			ident, err := quoteIdent(v)
			if err != nil {
				return nil, err
			}
			parts = append(parts, ident)
		case map[string]any:
			name, _ := v["name"].(string)
			alias, _ := v["alias"].(string)
			ident, err := quoteIdent(name)
			if err != nil {
				return nil, err
			}
			if alias != "" {
				ai, err := quoteIdent(alias)
				if err != nil {
					return nil, err
				}
				parts = append(parts, ident+" AS "+ai)
			} else {
				parts = append(parts, ident)
			}
		default:
			// encoding/json may give map after UseNumber; RawMessage objects already decoded
			b, _ := json.Marshal(col)
			var obj struct {
				Name  string `json:"name"`
				Alias string `json:"alias"`
			}
			if err := json.Unmarshal(b, &obj); err != nil || obj.Name == "" {
				return nil, fmt.Errorf("无法识别的列配置")
			}
			ident, err := quoteIdent(obj.Name)
			if err != nil {
				return nil, err
			}
			if obj.Alias != "" {
				ai, err := quoteIdent(obj.Alias)
				if err != nil {
					return nil, err
				}
				parts = append(parts, ident+" AS "+ai)
			} else {
				parts = append(parts, ident)
			}
		}
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT " + strings.Join(parts, ", ") + " FROM " + from}}, nil
}
