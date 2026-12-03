package resource

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Layout is the on-disk directory layout of a single run.
type Layout struct {
	Workspace  string
	WorkflowID string
	RunID      string
	RunDir     string
	TmpDir     string
	SessionDir string
	EventsPath string
	ReportPath string
}

// NewRunID returns a readable unique run identifier.
func NewRunID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().UTC().Format("20060102T150405Z")
	}
	return time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b[:])
}

// PrepareLayout creates the run directories under workspace.
// Official path: <workspace>/artifacts/workflows/<workflow-id>/runs/<run-id>/
func PrepareLayout(workspace, workflowID, runID string) (*Layout, error) {
	if workspace == "" {
		workspace = "workspace"
	}
	abs, err := filepath.Abs(workspace)
	if err != nil {
		return nil, fmt.Errorf("无法解析工作目录：%w", err)
	}
	if workflowID == "" || runID == "" {
		return nil, fmt.Errorf("workflow_id 与 run_id 不能为空")
	}
	runDir := filepath.Join(abs, "artifacts", "workflows", workflowID, "runs", runID)
	tmpDir := filepath.Join(runDir, "tmp")
	sessionDir := filepath.Join(tmpDir, "session")
	if err := os.MkdirAll(sessionDir, 0o755); err != nil {
		return nil, fmt.Errorf("无法创建运行目录：%w", err)
	}
	if err := os.MkdirAll(filepath.Join(runDir, "nodes"), 0o755); err != nil {
		return nil, fmt.Errorf("无法创建产物目录：%w", err)
	}
	return &Layout{
		Workspace:  abs,
		WorkflowID: workflowID,
		RunID:      runID,
		RunDir:     runDir,
		TmpDir:     tmpDir,
		SessionDir: sessionDir,
		EventsPath: filepath.Join(runDir, "events.jsonl"),
		ReportPath: filepath.Join(runDir, "report.json"),
	}, nil
}

// PortParquet is the official path of a node output snapshot.
func (l *Layout) PortParquet(nodeID, port string) string {
	return filepath.Join(l.RunDir, "nodes", nodeID, port+".parquet")
}

// CleanupTemp removes the session temporary directory after the run ends.
func (l *Layout) CleanupTemp() error {
	if l == nil || l.TmpDir == "" {
		return nil
	}
	return os.RemoveAll(l.TmpDir)
}
