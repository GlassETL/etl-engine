package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"github.com/GlassETL/etl-engine/internal/dataset"
)

// Config controls one independent DuckDB instance.
type Config struct {
	ID          string
	WorkDir     string
	Threads     int
	MemoryLimit string
	MaxTempSize string
}

// Session is one DuckDB instance plus a dedicated sql.Conn.
// database/sql.DB is a pool and must not be treated as a single connection.
type Session struct {
	id        string
	workDir   string
	tempDir   string
	dbPath    string
	connector *duckdb.Connector
	db        *sql.DB
	conn      *sql.Conn
	mu        sync.Mutex
	closed    bool
}

// Open creates an independent DuckDB instance and a dedicated connection.
func Open(ctx context.Context, cfg Config) (*Session, error) {
	if cfg.Threads <= 0 {
		cfg.Threads = 2
	}
	if cfg.MemoryLimit == "" {
		cfg.MemoryLimit = "2GB"
	}
	if cfg.MaxTempSize == "" {
		cfg.MaxTempSize = "4GB"
	}
	if cfg.ID == "" {
		cfg.ID = "session"
	}
	workDir, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return nil, opErr(cfg.ID, "abs_workdir", err)
	}
	tempDir := filepath.Join(workDir, "tmp")
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return nil, opErr(cfg.ID, "mkdir_tmp", err)
	}
	if err := rejectSQLLiteral(cfg.MemoryLimit); err != nil {
		return nil, opErr(cfg.ID, "validate_memory_limit", err)
	}
	if err := rejectSQLLiteral(cfg.MaxTempSize); err != nil {
		return nil, opErr(cfg.ID, "validate_max_temp", err)
	}
	if err := rejectSQLLiteral(tempDir); err != nil {
		return nil, opErr(cfg.ID, "validate_temp_dir", err)
	}

	dbPath := filepath.Join(workDir, "session.duckdb")
	quotedTemp, err := QuoteString(tempDir)
	if err != nil {
		return nil, opErr(cfg.ID, "quote_temp_dir", err)
	}
	connector, err := duckdb.NewConnector(dbPath, func(execer driver.ExecerContext) error {
		boot := []string{
			fmt.Sprintf("SET threads = %d", cfg.Threads),
			fmt.Sprintf("SET memory_limit = '%s'", cfg.MemoryLimit),
			"SET temp_directory = " + quotedTemp,
			fmt.Sprintf("SET max_temp_directory_size = '%s'", cfg.MaxTempSize),
		}
		for _, q := range boot {
			if _, err := execer.ExecContext(ctx, q, nil); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, opErr(cfg.ID, "new_connector", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(0)
	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		_ = connector.Close()
		return nil, opErr(cfg.ID, "dedicated_conn", err)
	}
	return &Session{
		id:        cfg.ID,
		workDir:   workDir,
		tempDir:   tempDir,
		dbPath:    dbPath,
		connector: connector,
		db:        db,
		conn:      conn,
	}, nil
}

// ID returns the session identifier.
func (s *Session) ID() string { return s.id }

// Conn returns the dedicated connection. Temporary tables are only visible on this connection.
func (s *Session) Conn() *sql.Conn { return s.conn }

// WorkDir is the session directory.
func (s *Session) WorkDir() string { return s.workDir }

// Close releases the dedicated connection, pool and connector.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var first error
	if s.conn != nil {
		if err := s.conn.Close(); err != nil && first == nil {
			first = opErr(s.id, "close_conn", err)
		}
		s.conn = nil
	}
	if s.db != nil {
		if err := s.db.Close(); err != nil && first == nil {
			first = opErr(s.id, "close_db", err)
		}
		s.db = nil
	}
	if s.connector != nil {
		if err := s.connector.Close(); err != nil && first == nil {
			first = opErr(s.id, "close_connector", err)
		}
		s.connector = nil
	}
	return first
}

// Exec runs a statement on the dedicated connection.
func (s *Session) Exec(ctx context.Context, node, op, query string, args ...any) error {
	_, err := s.conn.ExecContext(ctx, query, args...)
	return opErr(node, op, err)
}

// Query runs a query on the dedicated connection. The caller must close Rows.
func (s *Session) Query(ctx context.Context, node, op, query string, args ...any) (*sql.Rows, error) {
	rows, err := s.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, opErr(node, op, err)
	}
	return rows, nil
}

// CreateTableAs materializes a SELECT (or any query) into a table on the dedicated connection.
func (s *Session) CreateTableAs(ctx context.Context, node, table, query string) error {
	ident, err := QuoteIdent(table)
	if err != nil {
		return opErr(node, "quote_table", err)
	}
	sqlText := "CREATE OR REPLACE TABLE " + ident + " AS " + query
	return s.Exec(ctx, node, "create_table_as", sqlText)
}

// CopyToParquet writes a table to a Parquet file using an atomic temp+rename.
func (s *Session) CopyToParquet(ctx context.Context, node, table, dest string, compression string) error {
	if compression == "" {
		compression = "zstd"
	}
	switch strings.ToLower(compression) {
	case "zstd", "snappy", "gzip", "uncompressed":
	default:
		return opErr(node, "copy_parquet", fmt.Errorf("不支持的压缩方式 %s", compression))
	}
	ident, err := QuoteIdent(table)
	if err != nil {
		return opErr(node, "quote_table", err)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return opErr(node, "mkdir_parquet", err)
	}
	tmp := dest + ".tmp"
	_ = os.Remove(tmp)
	quoted, err := QuoteString(tmp)
	if err != nil {
		return opErr(node, "quote_parquet_path", err)
	}
	q := fmt.Sprintf("COPY (SELECT * FROM %s) TO %s (FORMAT PARQUET, COMPRESSION %s)", ident, quoted, strings.ToUpper(compression))
	if err := s.Exec(ctx, node, "copy_parquet", q); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return opErr(node, "rename_parquet", err)
	}
	return nil
}

// Count counts rows in a table. The value is only returned when the query succeeds.
func (s *Session) Count(ctx context.Context, node, table string) (*int64, error) {
	ident, err := QuoteIdent(table)
	if err != nil {
		return nil, opErr(node, "quote_table", err)
	}
	rows, err := s.Query(ctx, node, "count", "SELECT COUNT(*) FROM "+ident)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, opErr(node, "count", err)
		}
		return nil, opErr(node, "count", fmt.Errorf("COUNT(*) 没有返回结果"))
	}
	var n int64
	if err := rows.Scan(&n); err != nil {
		return nil, opErr(node, "count_scan", err)
	}
	if err := rows.Err(); err != nil {
		return nil, opErr(node, "count", err)
	}
	return &n, nil
}

// DescribeTable reads a table schema from DuckDB.
func (s *Session) DescribeTable(ctx context.Context, node, table string) (dataset.Schema, error) {
	ident, err := QuoteIdent(table)
	if err != nil {
		return dataset.Schema{}, opErr(node, "quote_table", err)
	}
	rows, err := s.Query(ctx, node, "describe", "DESCRIBE "+ident)
	if err != nil {
		return dataset.Schema{}, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return dataset.Schema{}, opErr(node, "describe_columns", err)
	}
	var schema dataset.Schema
	for rows.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return dataset.Schema{}, opErr(node, "describe_scan", err)
		}
		row := map[string]any{}
		for i, name := range cols {
			row[strings.ToLower(name)] = deref(raw[i])
		}
		field := dataset.Field{
			Name:     asString(first(row, "column_name", "name")),
			Type:     asString(first(row, "column_type", "type")),
			Nullable: nullableFrom(first(row, "null")),
		}
		field.Precision, field.Scale = parseDecimalPrecision(field.Type)
		schema.Fields = append(schema.Fields, field)
	}
	if err := rows.Err(); err != nil {
		return dataset.Schema{}, opErr(node, "describe", err)
	}
	return schema, nil
}

func first(m map[string]any, keys ...string) any {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			return v
		}
	}
	return nil
}

func deref(v any) any {
	return v
}

func asString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case []byte:
		return string(t)
	default:
		return fmt.Sprint(t)
	}
}

func nullableFrom(v any) bool {
	s := strings.ToUpper(asString(v))
	return s == "YES" || s == "TRUE" || s == "Y"
}

func parseDecimalPrecision(t string) (int, int) {
	u := strings.ToUpper(strings.TrimSpace(t))
	if !strings.HasPrefix(u, "DECIMAL(") && !strings.HasPrefix(u, "NUMERIC(") {
		return 0, 0
	}
	start := strings.Index(u, "(")
	end := strings.Index(u, ")")
	if start < 0 || end <= start {
		return 0, 0
	}
	parts := strings.Split(u[start+1:end], ",")
	if len(parts) != 2 {
		return 0, 0
	}
	return atoi(strings.TrimSpace(parts[0])), atoi(strings.TrimSpace(parts[1]))
}

func atoi(s string) int {
	n := 0
	for _, r := range s {
		if r < '0' || r > '9' {
			return 0
		}
		n = n*10 + int(r-'0')
	}
	return n
}

func rejectSQLLiteral(s string) error {
	if strings.ContainsAny(s, "'\x00") {
		return fmt.Errorf("值包含无法安全写入 SQL 字面量的字符")
	}
	return nil
}

// OpError annotates an engine error with node and operation context.
type OpError struct {
	Node string
	Op   string
	Err  error
}

func (e *OpError) Error() string {
	return fmt.Sprintf("节点 %s 在操作 %s 失败：%v", e.Node, e.Op, e.Err)
}

func (e *OpError) Unwrap() error { return e.Err }

func opErr(node, op string, err error) error {
	if err == nil {
		return nil
	}
	return &OpError{Node: node, Op: op, Err: err}
}
