package execution

import "time"

// EventType values.
const (
	EventRunStatus  = "run_status"
	EventNodeStatus = "node_status"
)

// ExecutionError is a structured, user-facing failure.
type ExecutionError struct {
	Code    string `json:"code"`
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message"`
	NodeID  string `json:"node_id,omitempty"`
}

func (e *ExecutionError) Error() string {
	if e == nil {
		return ""
	}
	if e.NodeID != "" {
		return e.Code + ": " + e.Message + "（节点 " + e.NodeID + "）"
	}
	return e.Code + ": " + e.Message
}

// Event is one append-only execution event. Sequence is monotonic within a run.
type Event struct {
	RunID     string          `json:"run_id"`
	Sequence  uint64          `json:"sequence"`
	NodeID    string          `json:"node_id,omitempty"`
	Port      string          `json:"port,omitempty"`
	SegmentID string          `json:"segment_id,omitempty"`
	Type      string          `json:"type"`
	Status    string          `json:"status"`
	Timestamp time.Time       `json:"timestamp"`
	Metrics   map[string]any  `json:"metrics,omitempty"`
	Error     *ExecutionError `json:"error,omitempty"`
}

// NodeState is the last observed status of a node in a run.
type NodeState struct {
	NodeID      string            `json:"node_id"`
	Type        string            `json:"type"`
	Version     int               `json:"version"`
	Status      string            `json:"status"`
	Phase       string            `json:"phase,omitempty"`
	StartedAt   *time.Time        `json:"started_at,omitempty"`
	FinishedAt  *time.Time        `json:"finished_at,omitempty"`
	DurationMS  *int64            `json:"duration_ms,omitempty"`
	RowCount    *int64            `json:"row_count,omitempty"`
	SegmentID   string            `json:"segment_id,omitempty"`
	OutputPorts []string          `json:"output_ports,omitempty"`
	Parquet     map[string]string `json:"parquet,omitempty"`
	Error       *ExecutionError   `json:"error,omitempty"`
}

// Report is the run summary written to report.json.
type Report struct {
	RunID        string               `json:"run_id"`
	ParentRunID  string               `json:"parent_run_id,omitempty"`
	ResumeFrom   string               `json:"resume_from,omitempty"`
	WorkflowID   string               `json:"workflow_id"`
	WorkflowName string               `json:"workflow_name,omitempty"`
	WorkflowHash string               `json:"workflow_hash,omitempty"`
	NodeHashes   map[string]string    `json:"node_hashes,omitempty"`
	Status       string               `json:"status"`
	Mode         string               `json:"mode"`
	StartedAt    time.Time            `json:"started_at"`
	FinishedAt   *time.Time           `json:"finished_at,omitempty"`
	DurationMS   *int64               `json:"duration_ms,omitempty"`
	Nodes        map[string]NodeState `json:"nodes"`
	EventPath    string               `json:"event_path"`
	ReportPath   string               `json:"report_path"`
	Error        *ExecutionError      `json:"error,omitempty"`
}
