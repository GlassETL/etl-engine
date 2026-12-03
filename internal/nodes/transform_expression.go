package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type exprOp struct{ spec node.NodeSpec }

func newExpression(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &exprOp{spec: spec}, nil
}

func (o *exprOp) Category() string { return node.CategoryTransform }

func (o *exprOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		KeepInputColumns *bool `json:"keep_input_columns"`
		Expressions      []struct {
			Alias      string `json:"alias"`
			Expression any    `json:"expression"`
		} `json:"expressions"`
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
	keep := true
	if cfg.KeepInputColumns != nil {
		keep = *cfg.KeepInputColumns
	}
	var parts []string
	if keep {
		parts = append(parts, "*")
	}
	if len(cfg.Expressions) == 0 {
		return nil, fmt.Errorf("请至少添加一个计算列")
	}
	for _, e := range cfg.Expressions {
		sql, err := compileExpr(e.Expression)
		if err != nil {
			return nil, err
		}
		alias, err := quoteIdent(e.Alias)
		if err != nil {
			return nil, err
		}
		parts = append(parts, "("+sql+") AS "+alias)
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT " + strings.Join(parts, ", ") + " FROM " + from}}, nil
}

func compileExpr(v any) (string, error) {
	switch t := v.(type) {
	case string:
		return "", fmt.Errorf("计算列请使用字段与函数点选生成的结构化表达式；手写表达式属于高级能力，当前执行器尚未开放任意字符串以免拼接 SQL")
	case map[string]any:
		if field, ok := t["field"].(string); ok && field != "" && t["op"] == nil {
			return quoteIdent(field)
		}
		if _, ok := t["value"]; ok && t["op"] == nil {
			return sqlValue(t["value"])
		}
		op, _ := t["op"].(string)
		args, _ := t["args"].([]any)
		if op == "" {
			return "", fmt.Errorf("表达式缺少运算符")
		}
		compiled := make([]string, 0, len(args))
		for _, a := range args {
			c, err := compileExpr(a)
			if err != nil {
				return "", err
			}
			compiled = append(compiled, c)
		}
		switch op {
		case "add", "sub", "mul", "div":
			if len(compiled) != 2 {
				return "", fmt.Errorf("算术运算需要两个参数")
			}
			sym := map[string]string{"add": "+", "sub": "-", "mul": "*", "div": "/"}[op]
			return "(" + compiled[0] + " " + sym + " " + compiled[1] + ")", nil
		case "abs", "lower", "upper", "trim":
			if len(compiled) != 1 {
				return "", fmt.Errorf("%s 需要一个参数", op)
			}
			return strings.ToUpper(op) + "(" + compiled[0] + ")", nil
		case "round":
			if len(compiled) < 1 || len(compiled) > 2 {
				return "", fmt.Errorf("round 需要 1 或 2 个参数")
			}
			return "ROUND(" + strings.Join(compiled, ", ") + ")", nil
		case "coalesce":
			if len(compiled) < 2 {
				return "", fmt.Errorf("coalesce 至少需要两个参数")
			}
			return "COALESCE(" + strings.Join(compiled, ", ") + ")", nil
		case "concat":
			if len(compiled) < 2 {
				return "", fmt.Errorf("concat 至少需要两个参数")
			}
			return "CONCAT(" + strings.Join(compiled, ", ") + ")", nil
		default:
			return "", fmt.Errorf("不支持的表达式函数 %s", op)
		}
	default:
		return "", fmt.Errorf("无法识别的表达式")
	}
}
