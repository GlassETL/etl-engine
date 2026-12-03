package preview

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func TestFromWorkflowSingleSourceNoEdges(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	in, err := os.ReadFile("/workspace/etl-engine/examples/data/orders.csv")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "data", "orders.csv"), in, 0o644); err != nil {
		t.Fatal(err)
	}
	raw := []byte(`{
		"version": 1,
		"workflow_id": "preview_one_node",
		"name": "one node",
		"resources": {"threads": 1, "memory_limit": "1GB", "max_temp_directory_size": "4GB", "timeout_seconds": 60},
		"execution": {"mode": "debug", "materialization": "auto"},
		"retention": {"success": {"keep_runs": 1, "keep_results": "all_completed"}, "failure": {"keep_runs": 1, "keep_results": "all_completed"}, "canceled": {"keep_runs": 1, "keep_results": "all_completed"}, "storage": {"type": "local", "format": "parquet", "compression": "zstd"}, "preview": {"enabled": true, "max_rows": 5}, "protect_pinned": true, "protect_referenced": true},
		"parameters": {},
		"nodes": [{"id": "src", "type": "source.csv", "version": 1, "config": {"path": "data/orders.csv", "header": true}}],
		"edges": []
	}`)
	p := filepath.Join(dir, "wf.json")
	if err := os.WriteFile(p, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	res, err := FromWorkflow(context.Background(), doc, reg, filepath.Join(dir, "ws"), "src", "out", 5, []string{dir})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Rows) == 0 {
		t.Fatal("expected preview rows from a single source node")
	}
}
