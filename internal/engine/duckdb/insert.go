package duckdb

import (
	"context"
	"database/sql/driver"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/dataset"
)

// CreateTable creates or replaces an empty table with the given schema.
func (s *Session) CreateTable(ctx context.Context, node, table string, schema dataset.Schema) error {
	ident, err := QuoteIdent(table)
	if err != nil {
		return opErr(node, "quote_table", err)
	}
	if len(schema.Fields) == 0 {
		return opErr(node, "create_table", fmt.Errorf("表 %s 至少需要一列", table))
	}
	parts := make([]string, 0, len(schema.Fields))
	for _, f := range schema.Fields {
		col, err := QuoteIdent(f.Name)
		if err != nil {
			return opErr(node, "quote_column", err)
		}
		typ, err := SanitizeType(f.QualifiedType())
		if err != nil {
			return opErr(node, "column_type", err)
		}
		parts = append(parts, col+" "+typ)
	}
	return s.Exec(ctx, node, "create_table", "CREATE OR REPLACE TABLE "+ident+" ("+strings.Join(parts, ", ")+")")
}

// InsertRows appends rows through the official DuckDB Appender on the dedicated connection.
func (s *Session) InsertRows(ctx context.Context, node, table string, columns []dataset.Field, rows [][]any) error {
	if len(rows) == 0 {
		return nil
	}
	return s.conn.Raw(func(dc any) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		drv, ok := dc.(driver.Conn)
		if !ok {
			return fmt.Errorf("驱动连接类型为 %T，不是 driver.Conn", dc)
		}
		app, err := duckdb.NewAppenderFromConn(drv, "", table)
		if err != nil {
			return opErr(node, "new_appender", err)
		}
		defer app.Close()
		for i, row := range rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			if len(row) != len(columns) {
				return opErr(node, "append_row", fmt.Errorf("第 %d 行列数 %d 与定义 %d 不一致", i+1, len(row), len(columns)))
			}
			vals := make([]any, len(row))
			for j, v := range row {
				cv, err := convertAppendValue(v, columns[j])
				if err != nil {
					return opErr(node, "append_row", fmt.Errorf("第 %d 行字段 %s：%w", i+1, columns[j].Name, err))
				}
				vals[j] = cv
			}
			dvals := make([]driver.Value, len(vals))
			for i, v := range vals {
				dvals[i] = v
			}
			if err := app.AppendRow(dvals...); err != nil {
				return opErr(node, "append_row", err)
			}
		}
		if err := app.Flush(); err != nil {
			return opErr(node, "appender_flush", err)
		}
		return nil
	})
}

// CopyToCSV writes a table to a CSV file using an atomic temp+rename.
func (s *Session) CopyToCSV(ctx context.Context, node, table, dest, delimiter string, header bool) error {
	if delimiter == "" {
		delimiter = ","
	}
	ident, err := QuoteIdent(table)
	if err != nil {
		return opErr(node, "quote_table", err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return opErr(node, "mkdir_csv", err)
	}
	tmp := dest + ".tmp"
	_ = os.Remove(tmp)
	quoted, err := QuoteString(tmp)
	if err != nil {
		return opErr(node, "quote_csv_path", err)
	}
	qd, err := QuoteString(delimiter)
	if err != nil {
		return opErr(node, "quote_delim", err)
	}
	hdr := "false"
	if header {
		hdr = "true"
	}
	q := fmt.Sprintf("COPY (SELECT * FROM %s) TO %s (FORMAT CSV, HEADER %s, DELIMITER %s)", ident, quoted, hdr, qd)
	if err := s.Exec(ctx, node, "copy_csv", q); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return opErr(node, "rename_csv", err)
	}
	return nil
}

// SanitizeType allows only a conservative DuckDB type whitelist.
func SanitizeType(typ string) (string, error) {
	t := strings.TrimSpace(typ)
	if t == "" {
		return "", fmt.Errorf("缺少类型")
	}
	u := strings.ToUpper(t)
	switch u {
	case "VARCHAR", "TEXT", "STRING", "BIGINT", "INTEGER", "INT", "SMALLINT", "TINYINT",
		"HUGEINT", "BOOLEAN", "BOOL", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "TIME", "INTERVAL",
		"BLOB", "JSON", "FLOAT", "DOUBLE", "UBIGINT", "UINTEGER":
		return u, nil
	}
	if strings.HasPrefix(u, "DECIMAL(") || strings.HasPrefix(u, "NUMERIC(") {
		end := strings.Index(u, ")")
		if end != len(u)-1 || !validDecimalParams(u) {
			return "", fmt.Errorf("不支持的 DECIMAL 类型 %s", typ)
		}
		return u, nil
	}
	if strings.HasPrefix(u, "VARCHAR(") && strings.HasSuffix(u, ")") {
		return "VARCHAR", nil
	}
	return "", fmt.Errorf("不支持的列类型 %s", typ)
}

func validDecimalParams(u string) bool {
	start := strings.Index(u, "(")
	end := strings.Index(u, ")")
	if start < 0 || end <= start {
		return false
	}
	parts := strings.Split(u[start+1:end], ",")
	if len(parts) != 2 {
		return false
	}
	p, s := atoi(strings.TrimSpace(parts[0])), atoi(strings.TrimSpace(parts[1]))
	return p >= 1 && p <= 38 && s >= 0 && s <= p
}

func convertAppendValue(v any, field dataset.Field) (any, error) {
	if v == nil {
		return nil, nil
	}
	u := strings.ToUpper(field.QualifiedType())
	if strings.Contains(u, "DECIMAL") || strings.Contains(u, "NUMERIC") {
		d, err := decimalFromAny(v)
		if err != nil {
			return nil, err
		}
		width, scale := uint8(18), uint8(4)
		if field.Precision > 0 {
			width = uint8(field.Precision)
			scale = uint8(field.Scale)
		} else if p, s := parseDecimalPrecision(u); p > 0 {
			width, scale = uint8(p), uint8(s)
		}
		return toDuckDBDecimal(d, width, scale)
	}
	switch t := v.(type) {
	case decimal.Decimal:
		return t.String(), nil
	case time.Time, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, []byte:
		return t, nil
	case string:
		if strings.Contains(u, "DATE") || strings.Contains(u, "TIME") {
			layouts := []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02"}
			for _, l := range layouts {
				if tm, err := time.Parse(l, t); err == nil {
					return tm, nil
				}
			}
			return nil, fmt.Errorf("无法把 %q 解析为日期或时间", t)
		}
		return t, nil
	case float64, float32:
		if strings.Contains(u, "DECIMAL") || strings.Contains(u, "NUMERIC") {
			return nil, fmt.Errorf("财务金额不能使用浮点值")
		}
		return t, nil
	default:
		return fmt.Sprint(v), nil
	}
}

func decimalFromAny(v any) (decimal.Decimal, error) {
	switch t := v.(type) {
	case decimal.Decimal:
		return t, nil
	case *decimal.Decimal:
		if t == nil {
			return decimal.Zero, nil
		}
		return *t, nil
	case string:
		return decimal.NewFromString(t)
	case int64:
		return decimal.NewFromInt(t), nil
	case int:
		return decimal.NewFromInt(int64(t)), nil
	case *big.Int:
		return decimal.NewFromBigInt(t, 0), nil
	case float64, float32:
		return decimal.Decimal{}, fmt.Errorf("财务金额不能使用浮点值")
	default:
		return decimal.NewFromString(fmt.Sprint(v))
	}
}

func toDuckDBDecimal(d decimal.Decimal, width, scale uint8) (duckdb.Decimal, error) {
	units := d.Shift(int32(scale))
	if !units.Equal(units.Truncate(0)) {
		return duckdb.Decimal{}, fmt.Errorf("%s 无法精确放入 DECIMAL(%d,%d)", d, width, scale)
	}
	i := new(big.Int)
	s := units.StringFixed(0)
	if _, ok := i.SetString(s, 10); !ok {
		return duckdb.Decimal{}, fmt.Errorf("无法解析整数金额 %q", s)
	}
	return duckdb.Decimal{Width: width, Scale: scale, Value: i}, nil
}
