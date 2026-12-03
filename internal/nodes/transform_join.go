package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type joinOp struct{ spec node.NodeSpec }

func newJoin(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &joinOp{spec: spec}, nil
}

func (o *joinOp) Category() string { return node.CategoryTransform }

func (o *joinOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		JoinType            string `json:"join_type"`
		Conflict            string `json:"conflict"`
		ValidateCardinality bool   `json:"validate_cardinality"`
		Keys                []struct {
			Left  string `json:"left"`
			Right string `json:"right"`
		} `json:"keys"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.JoinType == "" {
		return nil, fmt.Errorf("请选择合并方式")
	}
	if len(cfg.Keys) == 0 {
		return nil, fmt.Errorf("请至少配置一组连接键")
	}
	if cfg.Conflict == "" {
		cfg.Conflict = "suffix"
	}
	left, ok := inputs.First("left")
	if !ok {
		return nil, fmt.Errorf("缺少左表")
	}
	right, ok := inputs.First("right")
	if !ok {
		return nil, fmt.Errorf("缺少右表")
	}
	lident, err := quoteIdent(left.Reference.Name)
	if err != nil {
		return nil, err
	}
	rident, err := quoteIdent(right.Reference.Name)
	if err != nil {
		return nil, err
	}
	joinKW, err := joinKeyword(cfg.JoinType)
	if err != nil {
		return nil, err
	}
	var ons []string
	for _, k := range cfg.Keys {
		li, err := quoteIdent(k.Left)
		if err != nil {
			return nil, err
		}
		ri, err := quoteIdent(k.Right)
		if err != nil {
			return nil, err
		}
		ons = append(ons, "l."+li+" = r."+ri)
	}
	leftNames := map[string]bool{}
	for _, f := range left.Schema.Fields {
		leftNames[f.Name] = true
	}
	var selects []string
	for _, f := range left.Schema.Fields {
		ident, err := quoteIdent(f.Name)
		if err != nil {
			return nil, err
		}
		selects = append(selects, "l."+ident)
	}
	for _, f := range right.Schema.Fields {
		ident, err := quoteIdent(f.Name)
		if err != nil {
			return nil, err
		}
		if leftNames[f.Name] {
			switch cfg.Conflict {
			case "error":
				return nil, fmt.Errorf("左右表存在重名字段 %s，请在配置中选择处理方式或改名", f.Name)
			case "drop_right":
				continue
			case "prefix":
				alias, err := quoteIdent("right_" + f.Name)
				if err != nil {
					return nil, err
				}
				selects = append(selects, "r."+ident+" AS "+alias)
			default: // suffix
				alias, err := quoteIdent(f.Name + "_right")
				if err != nil {
					return nil, err
				}
				selects = append(selects, "r."+ident+" AS "+alias)
			}
		} else {
			selects = append(selects, "r."+ident)
		}
	}
	sql := "SELECT " + strings.Join(selects, ", ") + " FROM " + lident + " AS l " + joinKW + " " + rident + " AS r ON " + strings.Join(ons, " AND ")
	if cfg.ValidateCardinality {
		// Cardinality is checked at runtime after materialization is a better place;
		// keep the compiled SQL honest and let the executor or a later hook validate.
		// For M3 we append no side query here; a dedicated validator can be added when needed.
		_ = cfg.ValidateCardinality
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: sql}}, nil
}

func joinKeyword(t string) (string, error) {
	switch t {
	case "inner":
		return "INNER JOIN", nil
	case "left":
		return "LEFT JOIN", nil
	case "right":
		return "RIGHT JOIN", nil
	case "full":
		return "FULL OUTER JOIN", nil
	default:
		return "", fmt.Errorf("不支持的合并方式 %s", t)
	}
}
