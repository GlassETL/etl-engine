package nodes

import (
	"context"
	"fmt"
	"strings"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
)

type renameOp struct{ spec node.NodeSpec }
type castOp struct{ spec node.NodeSpec }
type unionOp struct{ spec node.NodeSpec }
type distinctOp struct{ spec node.NodeSpec }
type sortOp struct{ spec node.NodeSpec }
type limitOp struct{ spec node.NodeSpec }

func newRename(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &renameOp{spec: spec}, nil
}
func newCast(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &castOp{spec: spec}, nil
}
func newUnion(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &unionOp{spec: spec}, nil
}
func newDistinct(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &distinctOp{spec: spec}, nil
}
func newSort(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &sortOp{spec: spec}, nil
}
func newLimit(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &limitOp{spec: spec}, nil
}

func (o *renameOp) Category() string   { return node.CategoryTransform }
func (o *castOp) Category() string     { return node.CategoryTransform }
func (o *unionOp) Category() string    { return node.CategoryTransform }
func (o *distinctOp) Category() string { return node.CategoryTransform }
func (o *sortOp) Category() string     { return node.CategoryTransform }
func (o *limitOp) Category() string    { return node.CategoryTransform }

func (o *renameOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Mappings []struct {
			From string `json:"from"`
			To   string `json:"to"`
		} `json:"mappings"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Mappings) == 0 {
		return nil, fmt.Errorf("请至少添加一组字段重命名")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	rename := map[string]string{}
	seenTo := map[string]bool{}
	for _, m := range cfg.Mappings {
		if m.From == "" || m.To == "" {
			return nil, fmt.Errorf("重命名需要同时填写原字段和新字段名")
		}
		if seenTo[m.To] {
			return nil, fmt.Errorf("新字段名 %s 重复", m.To)
		}
		seenTo[m.To] = true
		rename[m.From] = m.To
	}
	var parts []string
	if len(in.Schema.Fields) == 0 {
		for _, m := range cfg.Mappings {
			a, err := quoteIdent(m.From)
			if err != nil {
				return nil, err
			}
			b, err := quoteIdent(m.To)
			if err != nil {
				return nil, err
			}
			parts = append(parts, a+" AS "+b)
		}
	} else {
		used := map[string]bool{}
		for _, f := range in.Schema.Fields {
			ident, err := quoteIdent(f.Name)
			if err != nil {
				return nil, err
			}
			if to, ok := rename[f.Name]; ok {
				ai, err := quoteIdent(to)
				if err != nil {
					return nil, err
				}
				parts = append(parts, ident+" AS "+ai)
				used[f.Name] = true
			} else {
				parts = append(parts, ident)
			}
		}
		for _, m := range cfg.Mappings {
			if !used[m.From] {
				return nil, fmt.Errorf("输入中没有字段 %s，无法重命名", m.From)
			}
		}
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT " + strings.Join(parts, ", ") + " FROM " + from}}, nil
}

func (o *castOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Columns []struct {
			Name  string `json:"name"`
			Type  string `json:"type"`
			Alias string `json:"alias"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Columns) == 0 {
		return nil, fmt.Errorf("请至少选择一个要转换类型的字段")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	casts := map[string]struct{ typ, alias string }{}
	for _, c := range cfg.Columns {
		if c.Name == "" || c.Type == "" {
			return nil, fmt.Errorf("类型转换需要字段名和目标类型")
		}
		typ, err := eng.SanitizeType(c.Type)
		if err != nil {
			return nil, fmt.Errorf("字段 %s：%w", c.Name, err)
		}
		casts[c.Name] = struct{ typ, alias string }{typ, c.Alias}
	}
	var parts []string
	if len(in.Schema.Fields) == 0 {
		for _, c := range cfg.Columns {
			ident, err := quoteIdent(c.Name)
			if err != nil {
				return nil, err
			}
			typ, _ := eng.SanitizeType(c.Type)
			expr := "CAST(" + ident + " AS " + typ + ")"
			alias := c.Alias
			if alias == "" {
				alias = c.Name
			}
			ai, err := quoteIdent(alias)
			if err != nil {
				return nil, err
			}
			parts = append(parts, expr+" AS "+ai)
		}
	} else {
		used := map[string]bool{}
		for _, f := range in.Schema.Fields {
			ident, err := quoteIdent(f.Name)
			if err != nil {
				return nil, err
			}
			if c, ok := casts[f.Name]; ok {
				expr := "CAST(" + ident + " AS " + c.typ + ")"
				alias := c.alias
				if alias == "" {
					alias = f.Name
				}
				ai, err := quoteIdent(alias)
				if err != nil {
					return nil, err
				}
				parts = append(parts, expr+" AS "+ai)
				used[f.Name] = true
			} else {
				parts = append(parts, ident)
			}
		}
		for name := range casts {
			if !used[name] {
				return nil, fmt.Errorf("输入中没有字段 %s，无法转换类型", name)
			}
		}
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT " + strings.Join(parts, ", ") + " FROM " + from}}, nil
}

func (o *unionOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		ByName bool  `json:"by_name"`
		All    *bool `json:"all"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	all := true
	if cfg.All != nil {
		all = *cfg.All
	}
	sets := inputs["in"]
	if len(sets) < 2 {
		return nil, fmt.Errorf("合并节点至少需要连接两路输入")
	}
	var parts []string
	for _, ds := range sets {
		ident, err := quoteIdent(ds.Reference.Name)
		if err != nil {
			return nil, err
		}
		parts = append(parts, "SELECT * FROM "+ident)
	}
	op := "UNION"
	if all {
		op = "UNION ALL"
	}
	if cfg.ByName {
		op += " BY NAME"
	}
	sql := strings.Join(parts, " "+op+" ")
	return map[string]node.Compiled{"out": {Port: "out", SQL: sql}}, nil
}

func (o *distinctOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Columns []string `json:"columns"`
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
	if len(cfg.Columns) == 0 {
		return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT DISTINCT * FROM " + from}}, nil
	}
	var cols []string
	for _, c := range cfg.Columns {
		ident, err := quoteIdent(c)
		if err != nil {
			return nil, err
		}
		cols = append(cols, ident)
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT DISTINCT ON (" + strings.Join(cols, ", ") + ") * FROM " + from}}, nil
}

func (o *sortOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Keys []struct {
			Field     string `json:"field"`
			Direction string `json:"direction"`
		} `json:"keys"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Keys) == 0 {
		return nil, fmt.Errorf("请至少选择一个排序字段")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, k := range cfg.Keys {
		ident, err := quoteIdent(k.Field)
		if err != nil {
			return nil, err
		}
		dir := strings.ToUpper(k.Direction)
		if dir == "" {
			dir = "ASC"
		}
		if dir != "ASC" && dir != "DESC" {
			return nil, fmt.Errorf("排序方向只能是升序（ASC）或降序（DESC）")
		}
		keys = append(keys, ident+" "+dir)
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT * FROM " + from + " ORDER BY " + strings.Join(keys, ", ")}}, nil
}

func (o *limitOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Limit  int `json:"limit"`
		Offset int `json:"offset"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Limit <= 0 {
		return nil, fmt.Errorf("请填写大于 0 的行数上限")
	}
	if cfg.Offset < 0 {
		return nil, fmt.Errorf("起始行不能为负数")
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入")
	}
	from, err := quoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	sql := fmt.Sprintf("SELECT * FROM %s LIMIT %d OFFSET %d", from, cfg.Limit, cfg.Offset)
	return map[string]node.Compiled{"out": {Port: "out", SQL: sql}}, nil
}
