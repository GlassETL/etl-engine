package testnodes

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
)

// Register adds M2 test-only operators. They are not part of the production catalog.
func Register(reg *node.Registry) error {
	defs := []node.Definition{
		{
			Type: "test.rows", Version: 1, Category: node.CategorySource,
			Title: "Test Rows", TitleZH: "测试数据行",
			DescriptionZH: "仅用于引擎测试的内存表，不是业务节点。",
			Outputs:       []node.Port{{Name: "out", TitleZH: "输出"}},
			ConfigSchema:  []byte(`{"type":"object","required":["columns"],"additionalProperties":false,"properties":{"columns":{"type":"array","minItems":1,"items":{"type":"object","required":["name","type"],"additionalProperties":false,"properties":{"name":{"type":"string"},"type":{"type":"string"},"nullable":{"type":"boolean"}}}},"rows":{"type":"array","items":{"type":"array"}}}}`),
		},
		{
			Type: "test.sql", Version: 1, Category: node.CategoryTransform,
			Title: "Test SQL", TitleZH: "测试 SQL",
			DescriptionZH: "仅用于引擎测试的受控 SELECT，不是业务节点。",
			Inputs:        []node.Port{{Name: "in", Required: true, TitleZH: "输入"}},
			Outputs:       []node.Port{{Name: "out", TitleZH: "输出"}},
			ConfigSchema:  []byte(`{"type":"object","required":["query"],"additionalProperties":false,"properties":{"query":{"type":"string","minLength":1}}}`),
		},
		{
			Type: "test.fail", Version: 1, Category: node.CategoryTransform,
			Title: "Test Fail", TitleZH: "测试失败",
			Inputs:       []node.Port{{Name: "in", Required: true, TitleZH: "输入"}},
			Outputs:      []node.Port{{Name: "out", TitleZH: "输出"}},
			ConfigSchema: []byte(`{"type":"object","additionalProperties":false,"properties":{"phase":{"type":"string","enum":["compiling","running","materializing"]},"message":{"type":"string"}}}`),
		},
		{
			Type: "test.sleep", Version: 1, Category: node.CategoryTransform,
			Title: "Test Sleep", TitleZH: "测试等待",
			Inputs:       []node.Port{{Name: "in", Required: true, TitleZH: "输入"}},
			Outputs:      []node.Port{{Name: "out", TitleZH: "输出"}},
			ConfigSchema: []byte(`{"type":"object","additionalProperties":false,"properties":{"sleep_ms":{"type":"integer","minimum":0}}}`),
		},
		{
			Type: "test.sink", Version: 1, Category: node.CategorySink,
			Title: "Test Sink", TitleZH: "测试输出",
			Inputs:       []node.Port{{Name: "in", Required: true, TitleZH: "输入"}},
			ConfigSchema: []byte(`{"type":"object","additionalProperties":false,"properties":{"fail":{"type":"boolean"}}}`),
		},
	}
	for _, def := range defs {
		if err := reg.Register(def); err != nil {
			return err
		}
	}
	if err := reg.RegisterFactory("test.rows", 1, func(spec node.NodeSpec, def *node.Definition) (node.Operator, error) {
		return &rowsOp{spec: spec}, nil
	}); err != nil {
		return err
	}
	if err := reg.RegisterFactory("test.sql", 1, func(spec node.NodeSpec, def *node.Definition) (node.Operator, error) {
		return &sqlOp{spec: spec}, nil
	}); err != nil {
		return err
	}
	if err := reg.RegisterFactory("test.fail", 1, func(spec node.NodeSpec, def *node.Definition) (node.Operator, error) {
		return &failOp{spec: spec}, nil
	}); err != nil {
		return err
	}
	if err := reg.RegisterFactory("test.sleep", 1, func(spec node.NodeSpec, def *node.Definition) (node.Operator, error) {
		return &sleepOp{spec: spec}, nil
	}); err != nil {
		return err
	}
	return reg.RegisterFactory("test.sink", 1, func(spec node.NodeSpec, def *node.Definition) (node.Operator, error) {
		return &sinkOp{spec: spec}, nil
	})
}

type rowsOp struct{ spec node.NodeSpec }

func (o *rowsOp) Category() string { return node.CategorySource }

func (o *rowsOp) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Columns []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable bool   `json:"nullable"`
		} `json:"columns"`
		Rows [][]any `json:"rows"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if len(cfg.Columns) == 0 {
		return nil, fmt.Errorf("test.rows 必须声明列")
	}
	table := eng.TableName(o.spec.ID, "out")
	ident, err := eng.QuoteIdent(table)
	if err != nil {
		return nil, err
	}
	cols := make([]string, 0, len(cfg.Columns))
	fields := make([]dataset.Field, 0, len(cfg.Columns))
	for _, c := range cfg.Columns {
		colIdent, err := eng.QuoteIdent(c.Name)
		if err != nil {
			return nil, err
		}
		decl := colIdent + " " + c.Type
		if !c.Nullable {
			decl += " NOT NULL"
		}
		cols = append(cols, decl)
		fields = append(fields, dataset.Field{Name: c.Name, Type: c.Type, Nullable: c.Nullable})
	}
	if err := env.Session.Exec(ctx, o.spec.ID, "create_test_rows", "CREATE OR REPLACE TABLE "+ident+" ("+strings.Join(cols, ", ")+")"); err != nil {
		return nil, err
	}
	if len(cfg.Rows) > 0 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO ")
		sb.WriteString(ident)
		sb.WriteString(" VALUES ")
		for i, row := range cfg.Rows {
			if len(row) != len(cfg.Columns) {
				return nil, fmt.Errorf("第 %d 行的列数与声明不一致", i+1)
			}
			if i > 0 {
				sb.WriteString(", ")
			}
			sb.WriteByte('(')
			for j, v := range row {
				if j > 0 {
					sb.WriteString(", ")
				}
				lit, err := sqlLiteral(v)
				if err != nil {
					return nil, err
				}
				sb.WriteString(lit)
			}
			sb.WriteByte(')')
		}
		if err := env.Session.Exec(ctx, o.spec.ID, "insert_test_rows", sb.String()); err != nil {
			return nil, err
		}
	}
	return dataset.Outputs{
		"out": {
			ID:     o.spec.ID + ".out",
			Schema: dataset.Schema{Fields: fields},
			Reference: dataset.DataReference{
				Type:      dataset.RefTable,
				SessionID: env.Session.ID(),
				Name:      table,
			},
		},
	}, nil
}

type sqlOp struct{ spec node.NodeSpec }

func (o *sqlOp) Category() string { return node.CategoryTransform }

func (o *sqlOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Query string `json:"query"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	q, err := bindInputSQL(cfg.Query, inputs)
	if err != nil {
		return nil, err
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: q}}, nil
}

type failOp struct{ spec node.NodeSpec }

func (o *failOp) Category() string { return node.CategoryTransform }

func (o *failOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		Phase   string `json:"phase"`
		Message string `json:"message"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Phase == "" {
		cfg.Phase = "running"
	}
	if cfg.Message == "" {
		cfg.Message = "测试注入失败"
	}
	if cfg.Phase == "compiling" {
		return nil, fmt.Errorf("%s", cfg.Message)
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入端口 in")
	}
	ident, err := eng.QuoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT * FROM " + ident}}, nil
}

// DelayedFail is implemented by test.fail so the executor can inject a failure after compile.
type DelayedFail interface {
	FailAfterCompile() (phase, message string)
}

func (o *failOp) FailAfterCompile() (phase string, message string) {
	var cfg struct {
		Phase   string `json:"phase"`
		Message string `json:"message"`
	}
	_ = decodeConfig(o.spec.Config, &cfg)
	if cfg.Phase == "" {
		cfg.Phase = "running"
	}
	if cfg.Message == "" {
		cfg.Message = "测试注入失败"
	}
	if cfg.Phase == "compiling" {
		return "", ""
	}
	return cfg.Phase, cfg.Message
}

type sleepOp struct{ spec node.NodeSpec }

func (o *sleepOp) Category() string { return node.CategoryTransform }

func (o *sleepOp) Compile(ctx context.Context, env *node.Env, inputs dataset.Inputs) (map[string]node.Compiled, error) {
	var cfg struct {
		SleepMS int `json:"sleep_ms"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.SleepMS > 0 {
		timer := time.NewTimer(time.Duration(cfg.SleepMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入端口 in")
	}
	ident, err := eng.QuoteIdent(in.Reference.Name)
	if err != nil {
		return nil, err
	}
	return map[string]node.Compiled{"out": {Port: "out", SQL: "SELECT * FROM " + ident}}, nil
}

type sinkOp struct{ spec node.NodeSpec }

func (o *sinkOp) Category() string { return node.CategorySink }

func (o *sinkOp) Write(ctx context.Context, env *node.Env, inputs dataset.Inputs) (*node.WriteResult, error) {
	var cfg struct {
		Fail bool `json:"fail"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	in, ok := inputs.First("in")
	if !ok {
		return nil, fmt.Errorf("缺少输入端口 in")
	}
	n, err := env.Session.Count(ctx, o.spec.ID, in.Reference.Name)
	if err != nil {
		return nil, err
	}
	if cfg.Fail {
		return nil, fmt.Errorf("测试 Sink 在确认行数后注入失败")
	}
	return &node.WriteResult{RowCount: n}, nil
}

func decodeConfig(raw json.RawMessage, dest any) error {
	if len(raw) == 0 {
		raw = []byte(`{}`)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(dest); err != nil {
		return fmt.Errorf("无法解析节点配置：%w", err)
	}
	return nil
}

func sqlLiteral(v any) (string, error) {
	if v == nil {
		return "NULL", nil
	}
	switch t := v.(type) {
	case bool:
		if t {
			return "TRUE", nil
		}
		return "FALSE", nil
	case json.Number:
		return t.String(), nil
	case float64, float32:
		return "", fmt.Errorf("测试数据禁止使用浮点类型，金额请用字符串")
	case string:
		return eng.QuoteString(t)
	default:
		// arrays from JSON numbers already handled; leftover ints from Go tests
		switch n := v.(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			return fmt.Sprint(n), nil
		}
		return "", fmt.Errorf("不支持的测试值类型 %T", v)
	}
}

func bindInputSQL(query string, inputs dataset.Inputs) (string, error) {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return "", fmt.Errorf("查询不能为空")
	}
	if strings.Contains(trimmed, ";") {
		return "", fmt.Errorf("测试 SQL 不允许包含多条语句")
	}
	upper := strings.ToUpper(trimmed)
	if !strings.HasPrefix(upper, "SELECT") && !strings.HasPrefix(upper, "WITH") {
		return "", fmt.Errorf("测试 SQL 只允许 SELECT 或 WITH 查询")
	}
	for _, banned := range []string{" INSERT ", " UPDATE ", " DELETE ", " DROP ", " ALTER ", " ATTACH ", " LOAD ", " INSTALL ", " COPY ", " PRAGMA ", " SET ", " EXPORT ", " IMPORT ", " CALL ", " CREATE ", " REPLACE "} {
		if strings.Contains(" "+upper+" ", banned) {
			return "", fmt.Errorf("测试 SQL 不允许包含 %s", strings.TrimSpace(banned))
		}
	}
	out := query
	for port, ds := range inputs {
		if len(ds) == 0 || ds[0].Reference.Name == "" {
			return "", fmt.Errorf("输入端口 %s 没有可用表", port)
		}
		ident, err := eng.QuoteIdent(ds[0].Reference.Name)
		if err != nil {
			return "", err
		}
		out = strings.ReplaceAll(out, "${"+port+"}", ident)
	}
	if strings.Contains(out, "${") {
		return "", fmt.Errorf("测试 SQL 存在未绑定的输入占位符")
	}
	return out, nil
}
