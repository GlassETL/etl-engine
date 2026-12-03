package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type filterOp struct{ spec node.NodeSpec }

func newFilter(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &filterOp{spec: spec}, nil
}

func (o *filterOp) Category() string { return node.CategoryTransform }

func (o *filterOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Condition any `json:"condition"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	where, err := compileCondition(cfg.Condition)
	if err != nil {
		return nil, err
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT * FROM " + from + " WHERE " + where}}, nil
}

func compileCondition(v any) (string, error) {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return "", fmt.Errorf("过滤条件格式不正确，请使用字段比较或且/或/非组合")
	}
	if ands, ok := m["and"]; ok {
		list, err := asList(ands)
		if err != nil {
			return "", err
		}
		parts, err := compileMany(list)
		if err != nil {
			return "", err
		}
		return "(" + strings.Join(parts, " AND ") + ")", nil
	}
	if ors, ok := m["or"]; ok {
		list, err := asList(ors)
		if err != nil {
			return "", err
		}
		parts, err := compileMany(list)
		if err != nil {
			return "", err
		}
		return "(" + strings.Join(parts, " OR ") + ")", nil
	}
	if not, ok := m["not"]; ok {
		inner, err := compileCondition(not)
		if err != nil {
			return "", err
		}
		return "(NOT " + inner + ")", nil
	}
	field, _ := m["field"].(string)
	op, _ := m["operator"].(string)
	if field == "" || op == "" {
		return "", fmt.Errorf("比较条件必须包含字段和运算符")
	}
	ident, err := quoteIdent(field)
	if err != nil {
		return "", err
	}
	switch op {
	case "is_null":
		return ident + " IS NULL", nil
	case "is_not_null":
		return ident + " IS NOT NULL", nil
	case "in", "not_in":
		vals, err := asList(m["value"])
		if err != nil {
			return "", fmt.Errorf("in / not_in 的值必须是列表")
		}
		if len(vals) == 0 {
			return "", fmt.Errorf("in / not_in 的值列表不能为空")
		}
		var lits []string
		for _, item := range vals {
			lit, err := sqlValue(item)
			if err != nil {
				return "", err
			}
			lits = append(lits, lit)
		}
		kw := "IN"
		if op == "not_in" {
			kw = "NOT IN"
		}
		return ident + " " + kw + " (" + strings.Join(lits, ", ") + ")", nil
	}
	lit, err := sqlValue(m["value"])
	if err != nil {
		return "", err
	}
	var sqlOp string
	switch op {
	case "eq":
		sqlOp = "="
	case "ne":
		sqlOp = "<>"
	case "gt":
		sqlOp = ">"
	case "gte":
		sqlOp = ">="
	case "lt":
		sqlOp = "<"
	case "lte":
		sqlOp = "<="
	case "like":
		sqlOp = "LIKE"
	default:
		return "", fmt.Errorf("不支持的比较运算符 %s", op)
	}
	return ident + " " + sqlOp + " " + lit, nil
}

func compileMany(list []any) ([]string, error) {
	parts := make([]string, 0, len(list))
	for _, item := range list {
		p, err := compileCondition(item)
		if err != nil {
			return nil, err
		}
		parts = append(parts, p)
	}
	return parts, nil
}

func asList(v any) ([]any, error) {
	list, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("期望列表")
	}
	return list, nil
}
