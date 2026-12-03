package node

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
)

// NodeSpec is the execution-facing view of a workflow node.
// It is defined here so this package does not import internal/workflow.
type NodeSpec struct {
	ID      string
	Type    string
	Version int
	Config  json.RawMessage
}

// Operator is created by a factory for one workflow node instance.
type Operator interface {
	Category() string
}

// Source prepares an input dataset (typically a table in the current session).
type Source interface {
	Operator
	Prepare(ctx context.Context, env *Env) (dataset.Outputs, error)
}

// Transform compiles a logical query against input datasets.
type Transform interface {
	Operator
	Compile(ctx context.Context, env *Env, inputs dataset.Inputs) (map[string]Compiled, error)
}

// Sink writes input datasets to an external or local destination.
type Sink interface {
	Operator
	Write(ctx context.Context, env *Env, inputs dataset.Inputs) (*WriteResult, error)
}

// Materializer produces one or more output tables directly (for example allocation).
// It is used when a transform cannot be expressed as a single SQL query per port.
type Materializer interface {
	Operator
	Materialize(ctx context.Context, env *Env, inputs dataset.Inputs) (dataset.Outputs, error)
}

// Compiled is a port-level query ready to be materialized. It is not a success status.
type Compiled struct {
	Port string
	SQL  string
}

// WriteResult is the outcome of a sink write.
type WriteResult struct {
	RowCount *int64
	URI      string
	Metrics  map[string]any
}

// Env is the execution context passed to an operator. Credentials must not be logged.
type Env struct {
	RunID       string
	Node        NodeSpec
	Definition  *Definition
	Session     Session
	WorkflowDir string
	AllowedDirs []string
	Connections map[string]connection.Resolved
	AllowSQL    bool
}

// Session is the subset of a DuckDB session needed by operators.
type Session interface {
	ID() string
	Exec(ctx context.Context, node, op, query string, args ...any) error
	Query(ctx context.Context, node, op, query string, args ...any) (*sql.Rows, error)
	CreateTableAs(ctx context.Context, node, table, query string) error
	CopyToParquet(ctx context.Context, node, table, dest, compression string) error
	Count(ctx context.Context, node, table string) (*int64, error)
	DescribeTable(ctx context.Context, node, table string) (dataset.Schema, error)
	CreateTable(ctx context.Context, node, table string, schema dataset.Schema) error
	InsertRows(ctx context.Context, node, table string, columns []dataset.Field, rows [][]any) error
	CopyToCSV(ctx context.Context, node, table, dest, delimiter string, header bool) error
}

// Factory constructs an operator for a node. It must not be registered from init().
type Factory func(spec NodeSpec, def *Definition) (Operator, error)
