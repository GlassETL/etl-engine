package artifact

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/resource"
)

const (
	StatePending       = "pending"
	StateAvailable     = "available"
	StatePartial       = "partial"
	StateNotRetained   = "not_retained"
	StateArchiveFailed = "archive_failed"
	StateDeleting      = "deleting"
	StateExpired       = "expired"
	StateMissing       = "missing"
)

// Item is one output port snapshot in a run manifest.
type Item struct {
	NodeID    string    `json:"node_id"`
	Port      string    `json:"port"`
	URI       string    `json:"uri"`
	RowCount  *int64    `json:"row_count"`
	Bytes     *int64    `json:"bytes,omitempty"`
	Checksum  string    `json:"checksum,omitempty"`
	State     string    `json:"state"`
	CreatedAt time.Time `json:"created_at"`
}

// Manifest describes the artifacts of one run. Run records are separate and are not deleted by prune.
type Manifest struct {
	WorkflowID string     `json:"workflow_id"`
	RunID      string     `json:"run_id"`
	Status     string     `json:"status"`
	Pinned     bool       `json:"pinned"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Items      []Item     `json:"items"`
}

func Path(layout *resource.Layout) string {
	return filepath.Join(layout.RunDir, "manifest.json")
}

func Load(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, err
	}
	return &m, nil
}

func Save(path string, m *Manifest) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// BuildFromReport inspects parquet files listed in the report and writes a manifest.
func BuildFromReport(layout *resource.Layout, rep *execution.Report, pinned bool) (*Manifest, error) {
	m := &Manifest{
		WorkflowID: layout.WorkflowID,
		RunID:      layout.RunID,
		Status:     rep.Status,
		Pinned:     pinned,
		FinishedAt: rep.FinishedAt,
	}
	for _, st := range rep.Nodes {
		for port, uri := range st.Parquet {
			item := Item{NodeID: st.NodeID, Port: port, URI: uri, RowCount: st.RowCount, State: StateAvailable, CreatedAt: time.Now().UTC()}
			if info, err := os.Stat(uri); err == nil {
				sz := info.Size()
				item.Bytes = &sz
				if sum, err := sha256File(uri); err == nil {
					item.Checksum = sum
				}
			} else if os.IsNotExist(err) {
				item.State = StateMissing
			} else {
				item.State = StateArchiveFailed
			}
			m.Items = append(m.Items, item)
		}
	}
	if err := Save(Path(layout), m); err != nil {
		return nil, err
	}
	return m, nil
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func PinFile(runDir string) string { return filepath.Join(runDir, "pinned") }

func IsPinned(runDir string) bool {
	_, err := os.Stat(PinFile(runDir))
	return err == nil
}

func SetPinned(runDir string, pinned bool) error {
	path := PinFile(runDir)
	if pinned {
		return os.WriteFile(path, []byte("1\n"), 0o644)
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func RunDir(workspace, workflowID, runID string) string {
	return filepath.Join(workspace, "artifacts", "workflows", workflowID, "runs", runID)
}

func ManifestPath(workspace, workflowID, runID string) string {
	return filepath.Join(RunDir(workspace, workflowID, runID), "manifest.json")
}

func ReportPath(workspace, workflowID, runID string) string {
	return filepath.Join(RunDir(workspace, workflowID, runID), "report.json")
}

func EventsPath(workspace, workflowID, runID string) string {
	return filepath.Join(RunDir(workspace, workflowID, runID), "events.jsonl")
}

func NodeParquet(workspace, workflowID, runID, nodeID, port string) string {
	return filepath.Join(RunDir(workspace, workflowID, runID), "nodes", nodeID, port+".parquet")
}

func fmtErr(err error) error { return fmt.Errorf("%w", err) }
