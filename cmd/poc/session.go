package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// Session is one independent DuckDB instance plus a dedicated sql.Conn.
// database/sql.DB is a pool and is not treated as a single connection.
type Session struct {
	WorkDir   string
	TempDir   string
	DBPath    string
	connector *duckdb.Connector
	DB        *sql.DB
	Conn      *sql.Conn
}

type SessionConfig struct {
	WorkDir     string
	Threads     int
	MemoryLimit string
	MaxTempSize string
}

func OpenSession(ctx context.Context, cfg SessionConfig) (*Session, error) {
	const node = "session"
	if cfg.Threads <= 0 {
		cfg.Threads = 2
	}
	if cfg.MemoryLimit == "" {
		cfg.MemoryLimit = "2GB"
	}
	if cfg.MaxTempSize == "" {
		cfg.MaxTempSize = "4GB"
	}
	workDir, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return nil, opErr(node, "abs_workdir", err)
	}
	tempDir := filepath.Join(workDir, "tmp")
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return nil, opErr(node, "mkdir_tmp", err)
	}
	dbPath := filepath.Join(workDir, "session.duckdb")
	if err := rejectSQLLiteral(workDir); err != nil {
		return nil, opErr(node, "validate_workdir", err)
	}
	if err := rejectSQLLiteral(cfg.MemoryLimit); err != nil {
		return nil, opErr(node, "validate_memory_limit", err)
	}
	if err := rejectSQLLiteral(cfg.MaxTempSize); err != nil {
		return nil, opErr(node, "validate_max_temp", err)
	}

	connector, err := duckdb.NewConnector(dbPath, func(execer driver.ExecerContext) error {
		boot := []string{
			fmt.Sprintf("SET threads = %d", cfg.Threads),
			fmt.Sprintf("SET memory_limit = '%s'", cfg.MemoryLimit),
			fmt.Sprintf("SET temp_directory = '%s'", sqlQuote(tempDir)),
			fmt.Sprintf("SET max_temp_directory_size = '%s'", cfg.MaxTempSize),
		}
		for _, q := range boot {
			if _, err := execer.ExecContext(ctx, q, nil); err != nil {
				return opErr(node, "boot_set", err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, opErr(node, "new_connector", err)
	}

	db := sql.OpenDB(connector)
	// Isolation checks need a second connection; pipelines hold Conn.
	db.SetMaxOpenConns(4)
	db.SetMaxIdleConns(0)

	conn, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		_ = connector.Close()
		return nil, opErr(node, "dedicated_conn", err)
	}

	return &Session{
		WorkDir:   workDir,
		TempDir:   tempDir,
		DBPath:    dbPath,
		connector: connector,
		DB:        db,
		Conn:      conn,
	}, nil
}

func (s *Session) Close() error {
	var first error
	if s.Conn != nil {
		if err := s.Conn.Close(); err != nil && first == nil {
			first = opErr("session", "close_conn", err)
		}
		s.Conn = nil
	}
	if s.DB != nil {
		if err := s.DB.Close(); err != nil && first == nil {
			first = opErr("session", "close_db", err)
		}
		s.DB = nil
	}
	if s.connector != nil {
		if err := s.connector.Close(); err != nil && first == nil {
			first = opErr("session", "close_connector", err)
		}
		s.connector = nil
	}
	return first
}

func (s *Session) Exec(ctx context.Context, node, op, query string, args ...any) error {
	_, err := s.Conn.ExecContext(ctx, query, args...)
	return opErr(node, op, err)
}

func (s *Session) Query(ctx context.Context, node, op, query string, args ...any) (*sql.Rows, error) {
	rows, err := s.Conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, opErr(node, op, err)
	}
	return rows, nil
}

func rejectSQLLiteral(s string) error {
	if strings.ContainsAny(s, "'\x00") {
		return fmt.Errorf("value contains characters that cannot be safely embedded in a SQL literal")
	}
	return nil
}

func sqlQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}
