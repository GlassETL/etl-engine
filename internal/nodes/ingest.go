package nodes

import (
	"context"
	"fmt"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/node"
)

func outputsFromTable(ctx context.Context, env *node.Env, nodeID, port, table string) (dataset.Outputs, error) {
	schema, err := env.Session.DescribeTable(ctx, nodeID, table)
	if err != nil {
		return nil, err
	}
	return dataset.Outputs{port: {
		ID:     nodeID + "." + port,
		Schema: schema,
		Reference: dataset.DataReference{
			Type: dataset.RefTable, SessionID: env.Session.ID(), Name: table,
		},
	}}, nil
}

func loadRecords(ctx context.Context, env *node.Env, nodeID, port string, schema dataset.Schema, rows [][]any) (dataset.Outputs, error) {
	table := eng.TableName(nodeID, port)
	if err := env.Session.CreateTable(ctx, nodeID, table, schema); err != nil {
		return nil, err
	}
	if err := env.Session.InsertRows(ctx, nodeID, table, schema.Fields, rows); err != nil {
		return nil, err
	}
	return outputsFromTable(ctx, env, nodeID, port, table)
}

func queryRowMaps(ctx context.Context, env *node.Env, nodeID, table string) ([]map[string]any, []string, error) {
	ident, err := quoteIdent(table)
	if err != nil {
		return nil, nil, err
	}
	rows, err := env.Session.Query(ctx, nodeID, "scan", "SELECT * FROM "+ident)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, nil, err
	}
	var out []map[string]any
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, nil, err
		}
		m := map[string]any{}
		for i, name := range cols {
			m[name] = normalizeCell(raw[i])
		}
		out = append(out, m)
	}
	return out, cols, rows.Err()
}

func normalizeCell(v any) any {
	switch t := v.(type) {
	case nil:
		return nil
	case []byte:
		return string(t)
	case duckdb.Decimal:
		if t.Value == nil {
			return decimal.Zero
		}
		return decimal.NewFromBigInt(t.Value, -int32(t.Scale))
	default:
		return v
	}
}

func cellString(v any) (string, bool) {
	if v == nil {
		return "", false
	}
	switch t := v.(type) {
	case string:
		return t, true
	default:
		s := strings.TrimSpace(fmt.Sprint(t))
		if s == "" || s == "<nil>" {
			return "", false
		}
		return s, true
	}
}

func cellDecimal(v any) (decimal.Decimal, bool, error) {
	if v == nil {
		return decimal.Zero, false, nil
	}
	switch t := v.(type) {
	case decimal.Decimal:
		return t, true, nil
	case string:
		d, err := decimal.NewFromString(strings.TrimSpace(t))
		return d, true, err
	case int64:
		return decimal.NewFromInt(t), true, nil
	case int32:
		return decimal.NewFromInt(int64(t)), true, nil
	case int:
		return decimal.NewFromInt(int64(t)), true, nil
	default:
		d, err := decimal.NewFromString(strings.TrimSpace(fmt.Sprint(t)))
		return d, true, err
	}
}

func columnTypes(cols []struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable *bool  `json:"nullable"`
}) (dataset.Schema, error) {
	var s dataset.Schema
	for _, c := range cols {
		if c.Name == "" || c.Type == "" {
			return s, fmt.Errorf("列类型声明需要名称和类型")
		}
		f := dataset.Field{Name: c.Name, Type: c.Type, Nullable: c.Nullable == nil || *c.Nullable}
		if t, err := eng.SanitizeType(c.Type); err != nil {
			return s, fmt.Errorf("字段 %s：%w", c.Name, err)
		} else {
			f.Type = t
			f.Precision, f.Scale = parseTypePrec(t)
		}
		s.Fields = append(s.Fields, f)
	}
	return s, nil
}

func parseTypePrec(t string) (int, int) {
	u := strings.ToUpper(t)
	if !strings.HasPrefix(u, "DECIMAL(") && !strings.HasPrefix(u, "NUMERIC(") {
		return 0, 0
	}
	start := strings.Index(u, "(")
	end := strings.Index(u, ")")
	var p, s int
	fmt.Sscanf(u[start+1:end], "%d,%d", &p, &s)
	return p, s
}

func duckTypeSQL(t string) string { return t }
