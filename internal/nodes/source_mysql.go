package nodes

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	"github.com/GlassETL/etl-engine/internal/node"
)

type mysqlSource struct{ spec node.NodeSpec }

func newMySQLSource(spec node.NodeSpec, _ *node.Definition) (node.Operator, error) {
	return &mysqlSource{spec: spec}, nil
}

func (o *mysqlSource) Category() string { return node.CategorySource }

func (o *mysqlSource) Prepare(ctx context.Context, env *node.Env) (dataset.Outputs, error) {
	var cfg struct {
		Connection string `json:"connection"`
		Database   string `json:"database"`
		Table      string `json:"table"`
		Query      string `json:"query"`
		Columns    []struct {
			Name     string `json:"name"`
			Type     string `json:"type"`
			Nullable *bool  `json:"nullable"`
		} `json:"columns"`
	}
	if err := decodeConfig(o.spec.Config, &cfg); err != nil {
		return nil, err
	}
	if cfg.Connection == "" {
		return nil, fmt.Errorf("请选择 MySQL 连接")
	}
	connCfg, err := connection.Lookup(env.Connections, cfg.Connection, "mysql")
	if err != nil {
		return nil, err
	}
	dbName := cfg.Database
	if dbName == "" {
		dbName = connCfg.Config.Database
	}
	if strings.TrimSpace(cfg.Query) != "" && (env == nil || !env.AllowSQL) {
		return nil, fmt.Errorf("MySQL 自定义 SQL 默认关闭。请在主路径中选择数据表；管理员可添加 --allow-sql 开启高级查询")
	}
	query, err := mysqlSelectSQL(cfg.Table, cfg.Query, dbName)
	if err != nil {
		return nil, err
	}
	db, err := openMySQL(ctx, connCfg, dbName)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("查询 MySQL 失败：%w", err)
	}
	defer rows.Close()
	schema, data, err := scanSQLRows(rows, cfg.Columns)
	if err != nil {
		return nil, err
	}
	return loadRecords(ctx, env, o.spec.ID, "out", schema, data)
}

func mysqlSelectSQL(table, query, database string) (string, error) {
	if strings.TrimSpace(query) != "" {
		s, err := validateSelectSQL(query)
		if err != nil {
			return "", fmt.Errorf("自定义 SQL 是高级选项：%w", err)
		}
		return s, nil
	}
	if table == "" {
		return "", fmt.Errorf("请选择要读取的表，或在高级选项中填写只读 SQL")
	}
	if err := rejectIdent(table); err != nil {
		return "", fmt.Errorf("表名非法：%w", err)
	}
	ident := "`" + strings.ReplaceAll(table, "`", "``") + "`"
	if database != "" {
		if err := rejectIdent(database); err != nil {
			return "", fmt.Errorf("数据库名非法：%w", err)
		}
		ident = "`" + strings.ReplaceAll(database, "`", "``") + "`." + ident
	}
	return "SELECT * FROM " + ident, nil
}

func openMySQL(ctx context.Context, cfg connection.Resolved, database string) (*sql.DB, error) {
	c := mysqldriver.NewConfig()
	c.User = cfg.Config.Username
	c.Passwd = cfg.Password
	c.Net = "tcp"
	c.Addr = cfg.Addr()
	if database != "" {
		c.DBName = database
	} else {
		c.DBName = cfg.Config.Database
	}
	c.ParseTime = true
	c.Timeout = 5 * time.Second
	c.ReadTimeout = 30 * time.Second
	c.Params = map[string]string{"charset": "utf8mb4"}
	db, err := sql.Open("mysql", c.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("无法打开 MySQL 连接（%s）：%w", cfg.Redacted(), err)
	}
	db.SetMaxOpenConns(2)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("MySQL 连接测试失败（%s）：%w", cfg.Redacted(), err)
	}
	return db, nil
}

// PingMySQL tests a resolved MySQL connection.
func PingMySQL(ctx context.Context, cfg connection.Resolved) error {
	db, err := openMySQL(ctx, cfg, cfg.Config.Database)
	if err != nil {
		return err
	}
	return db.Close()
}

func scanSQLRows(rows *sql.Rows, declared []struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Nullable *bool  `json:"nullable"`
}) (dataset.Schema, [][]any, error) {
	cols, err := rows.Columns()
	if err != nil {
		return dataset.Schema{}, nil, err
	}
	types, _ := rows.ColumnTypes()
	var schema dataset.Schema
	if len(declared) > 0 {
		schema, err = columnTypes(declared)
		if err != nil {
			return schema, nil, err
		}
	} else {
		for i, name := range cols {
			f := dataset.Field{Name: name, Type: "VARCHAR", Nullable: true}
			if types != nil && i < len(types) {
				f.Type = mapDBType(types[i].DatabaseTypeName())
				f.Precision, f.Scale = parseTypePrec(f.Type)
			}
			schema.Fields = append(schema.Fields, f)
		}
	}
	idx := map[string]int{}
	for i, n := range cols {
		idx[n] = i
	}
	var data [][]any
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return schema, nil, err
		}
		row := make([]any, len(schema.Fields))
		for j, f := range schema.Fields {
			src := j
			if k, ok := idx[f.Name]; ok {
				src = k
			} else if j < len(raw) {
				src = j
			}
			row[j] = coerceSQLValue(raw[src], f)
		}
		data = append(data, row)
	}
	return schema, data, rows.Err()
}

func mapDBType(t string) string {
	u := strings.ToUpper(strings.TrimSpace(t))
	switch {
	case strings.Contains(u, "DECIMAL") || strings.Contains(u, "NUMERIC") || u == "NEWDECIMAL":
		if !strings.Contains(u, "(") {
			return "DECIMAL(18,4)"
		}
		return u
	case strings.Contains(u, "BIGINT"):
		return "BIGINT"
	case strings.Contains(u, "INT"):
		return "BIGINT"
	case u == "DATE":
		return "DATE"
	case strings.Contains(u, "TIME"):
		return "TIMESTAMP"
	case strings.Contains(u, "BOOL"):
		return "BOOLEAN"
	default:
		return "VARCHAR"
	}
}

func coerceSQLValue(v any, f dataset.Field) any {
	if v == nil {
		return nil
	}
	if b, ok := v.([]byte); ok {
		s := string(b)
		u := strings.ToUpper(f.QualifiedType())
		if strings.Contains(u, "DECIMAL") || strings.Contains(u, "NUMERIC") {
			d, err := decimal.NewFromString(s)
			if err == nil {
				return d
			}
		}
		return s
	}
	return normalizeCell(v)
}
