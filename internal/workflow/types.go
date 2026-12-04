package workflow

import "encoding/json"

// CurrentVersion is the only protocol version accepted in v0.2.
const CurrentVersion = 1

// Default retention and execution values when the document omits them.
const (
	DefaultExecutionMode      = "debug"
	DefaultMaterialization    = "auto"
	DefaultKeepSuccess        = 3
	DefaultKeepFailure        = 5
	DefaultKeepCanceled       = 1
	DefaultKeepResults        = "all_completed"
	DefaultStorageType        = "local"
	DefaultStorageFormat      = "parquet"
	DefaultStorageCompression = "zstd"
	DefaultPreviewEnabled     = true
	DefaultPreviewMaxRows     = 100
	DefaultProtectPinned      = true
	DefaultProtectReferenced  = true
)

// Workflow is the execution protocol document. Layout data is not part of this type.
type Workflow struct {
	Version    int                  `json:"version"`
	WorkflowID string               `json:"workflow_id"`
	Name       string               `json:"name,omitempty"`
	Resources  Resources            `json:"resources"`
	Execution  Execution            `json:"execution"`
	Retention  Retention            `json:"retention"`
	Parameters map[string]Parameter `json:"parameters,omitempty"`
	Nodes      []Node               `json:"nodes"`
	Edges      []Edge               `json:"edges"`
}

// Resources describes DuckDB session limits. Values are validated, not applied, in M1.
type Resources struct {
	Threads              int    `json:"threads,omitempty"`
	MemoryLimit          string `json:"memory_limit,omitempty"`
	MaxTempDirectorySize string `json:"max_temp_directory_size,omitempty"`
	TimeoutSeconds       *int   `json:"timeout_seconds,omitempty"`
}

// Execution selects run mode and materialization strategy.
type Execution struct {
	Mode             string   `json:"mode,omitempty"`
	Materialization  string   `json:"materialization,omitempty"`
	MaterializeNodes []string `json:"materialize_nodes,omitempty"`
}

// Retention is the N/M/K keep policy for a stable workflow_id.
type Retention struct {
	Success           KeepPolicy `json:"success"`
	Failure           KeepPolicy `json:"failure"`
	Canceled          KeepPolicy `json:"canceled"`
	Storage           Storage    `json:"storage"`
	Preview           Preview    `json:"preview"`
	ProtectPinned     *bool      `json:"protect_pinned,omitempty"`
	ProtectReferenced *bool      `json:"protect_referenced,omitempty"`
	MaxAge            string     `json:"max_age,omitempty"`
	MaxBytes          *int64     `json:"max_bytes,omitempty"`
}

// KeepPolicy is the keep count and result class for one terminal state.
type KeepPolicy struct {
	KeepRuns    *int   `json:"keep_runs,omitempty"`
	KeepResults string `json:"keep_results,omitempty"`
}

// Storage describes how retained artifacts are stored.
type Storage struct {
	Type        string `json:"type,omitempty"`
	Format      string `json:"format,omitempty"`
	Compression string `json:"compression,omitempty"`
}

// Preview is the retained-result preview policy.
type Preview struct {
	Enabled *bool `json:"enabled,omitempty"`
	MaxRows *int  `json:"max_rows,omitempty"`
}

// Parameter is a typed workflow parameter. Values are not substituted into SQL text.
type Parameter struct {
	Type    string `json:"type"`
	Value   any    `json:"value,omitempty"`
	Default any    `json:"default,omitempty"`
}

// Node is one operator in the DAG.
type Node struct {
	ID      string          `json:"id"`
	Type    string          `json:"type"`
	Version int             `json:"version"`
	Config  json.RawMessage `json:"config"`
}

// Edge connects a source port to a target port. Both ports are required.
type Edge struct {
	Source     string `json:"source"`
	SourcePort string `json:"source_port"`
	Target     string `json:"target"`
	TargetPort string `json:"target_port"`
}

// ApplyDefaults fills omitted execution and retention fields with system defaults.
// It must be called only after the document has passed validation of provided values.
func (w *Workflow) ApplyDefaults() {
	if w.Execution.Mode == "" {
		w.Execution.Mode = DefaultExecutionMode
	}
	if w.Execution.Materialization == "" {
		w.Execution.Materialization = DefaultMaterialization
	}
	applyKeep(&w.Retention.Success, DefaultKeepSuccess)
	applyKeep(&w.Retention.Failure, DefaultKeepFailure)
	applyKeep(&w.Retention.Canceled, DefaultKeepCanceled)
	if w.Retention.Storage.Type == "" {
		w.Retention.Storage.Type = DefaultStorageType
	}
	if w.Retention.Storage.Format == "" {
		w.Retention.Storage.Format = DefaultStorageFormat
	}
	if w.Retention.Storage.Compression == "" {
		w.Retention.Storage.Compression = DefaultStorageCompression
	}
	if w.Retention.Preview.Enabled == nil {
		v := DefaultPreviewEnabled
		w.Retention.Preview.Enabled = &v
	}
	if w.Retention.Preview.MaxRows == nil {
		v := DefaultPreviewMaxRows
		w.Retention.Preview.MaxRows = &v
	}
	if w.Retention.ProtectPinned == nil {
		v := DefaultProtectPinned
		w.Retention.ProtectPinned = &v
	}
	if w.Retention.ProtectReferenced == nil {
		v := DefaultProtectReferenced
		w.Retention.ProtectReferenced = &v
	}
}

func applyKeep(p *KeepPolicy, defaultRuns int) {
	if p.KeepRuns == nil {
		v := defaultRuns
		p.KeepRuns = &v
	}
	if p.KeepResults == "" {
		p.KeepResults = DefaultKeepResults
	}
}

// Node returns the node with the given id.
func (w *Workflow) Node(id string) *Node {
	if w == nil {
		return nil
	}
	for i := range w.Nodes {
		if w.Nodes[i].ID == id {
			return &w.Nodes[i]
		}
	}
	return nil
}
