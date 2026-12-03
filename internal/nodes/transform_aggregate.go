package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type aggOp struct{ spec node.NodeSpec }

func newAggregate(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &aggOp{spec: spec}, nil
}

func (o *aggOp) Category() string { return node.CategoryTransform }

func (o *aggOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		GroupBy      []string `json:"group_by"`
		Aggregations []struct {
			Field    string `json:"field"`
			Function string `json:"function"`
			Alias    string `json:"alias"`
		} `json:"aggregations"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Aggregations) == 0 {
		return nil, fmt.Errorf("请至少添加一个汇总指标")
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
	for _, g := range cfg.GroupBy {
		ident, err := quoteIdent(g)
		if err != nil {
			return nil, err
		}
		parts = append(parts, ident)
	}
	for _, a := range cfg.Aggregations {
		alias, err := quoteIdent(a.Alias)
		if err != nil {
			return nil, err
		}
		expr, err := aggExpr(a.Function, a.Field)
		if err != nil {
			return nil, err
		}
		parts = append(parts, expr+" AS "+alias)
	}
	sql := "SELECT " + strings.Join(parts, ", ") + " FROM " + from
	if len(cfg.GroupBy) > 0 {
		var gs []string
		for _, g := range cfg.GroupBy {
			ident, err := quoteIdent(g)
			if err != nil {
				return nil, err
			}
			gs = append(gs, ident)
		}
		sql += " GROUP BY " + strings.Join(gs, ", ")
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: sql}}, nil
}

func aggExpr(fn, field string) (string, error) {
	switch fn {
	case "count":
		if field == "" || field == "*" {
			return "COUNT(*)", nil
		}
		ident, err := quoteIdent(field)
		if err != nil {
			return "", err
		}
		return "COUNT(" + ident + ")", nil
	case "count_distinct":
		if field == "" {
			return "", fmt.Errorf("去重计数必须选择字段")
		}
		ident, err := quoteIdent(field)
		if err != nil {
			return "", err
		}
		return "COUNT(DISTINCT " + ident + ")", nil
	case "sum", "avg", "min", "max":
		if field == "" {
			return "", fmt.Errorf("%s 必须选择字段", fn)
		}
		ident, err := quoteIdent(field)
		if err != nil {
			return "", err
		}
		return strings.ToUpper(fn) + "(" + ident + ")", nil
	default:
		return "", fmt.Errorf("不支持的汇总函数 %s", fn)
	}
}
