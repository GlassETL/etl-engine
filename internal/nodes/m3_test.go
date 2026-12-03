package nodes_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/preview"
	"github.com/GlassETL/etl-engine/internal/retention"
	"github.com/GlassETL/etl-engine/internal/testnodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func TestSkuSalesAndJoin(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	sales, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_sales.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(context.Background(), sales, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("sales status=%s %v", res.Report.Status, res.Report.Error)
	}
	page, err := preview.FromArtifact(context.Background(), ws, "sku_sales", res.Report.RunID, "sales", "out", 100)
	if err != nil {
		t.Fatal(err)
	}
	if page.RowCount == nil || *page.RowCount == 0 {
		t.Fatalf("empty aggregate preview")
	}
	foundZero := false
	for _, row := range page.Rows {
		if sku, ok := row["sku"].(string); ok && len(sku) >= 3 && sku[:3] == "000" {
			foundZero = true
		}
	}
	if !foundZero {
		t.Fatalf("expected leading-zero SKU in preview: %+v", page.Rows)
	}

	joinDoc, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_join.json"))
	if err != nil {
		t.Fatal(err)
	}
	joinRes, err := executor.Run(context.Background(), joinDoc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	if joinRes.Report.Status != execution.StatusSucceeded {
		t.Fatalf("join status=%s %v", joinRes.Report.Status, joinRes.Report.Error)
	}
	if joinRes.Report.Nodes["joined"].RowCount == nil || *joinRes.Report.Nodes["joined"].RowCount <= 0 {
		t.Fatalf("join rows=%v", joinRes.Report.Nodes["joined"].RowCount)
	}
}

func TestEditPreviewDoesNotWriteSink(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	// copy workflow and data into an isolated dir
	dataDir := filepath.Join(dir, "data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatal(err)
	}
	src, err := os.ReadFile(filepath.Join("..", "..", "examples", "data", "orders.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "orders.csv"), src, 0o644); err != nil {
		t.Fatal(err)
	}
	wf, err := os.ReadFile(filepath.Join("..", "..", "examples", "sku_sales.json"))
	if err != nil {
		t.Fatal(err)
	}
	wfPath := filepath.Join(dir, "wf.json")
	if err := os.WriteFile(wfPath, wf, 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(wfPath)
	if err != nil {
		t.Fatal(err)
	}
	sinkPath := filepath.Join(dir, "output", "sales.parquet")
	page, err := preview.FromWorkflow(context.Background(), doc, reg, filepath.Join(dir, "ws"), "output", "out", 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	if page.Source != "edit_preview" {
		t.Fatalf("source=%s", page.Source)
	}
	if _, err := os.Stat(sinkPath); !os.IsNotExist(err) {
		t.Fatalf("sink should not be written during preview, err=%v", err)
	}
	if page.RowCount == nil || *page.RowCount == 0 {
		t.Fatalf("expected preview rows")
	}
}

func TestHistoricalPreviewIgnoresLaterSourceChange(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	_ = os.MkdirAll(dataDir, 0o755)
	src, _ := os.ReadFile(filepath.Join("..", "..", "examples", "data", "orders.csv"))
	if err := os.WriteFile(filepath.Join(dataDir, "orders.csv"), src, 0o644); err != nil {
		t.Fatal(err)
	}
	wf, _ := os.ReadFile(filepath.Join("..", "..", "examples", "sku_sales.json"))
	wfPath := filepath.Join(dir, "wf.json")
	_ = os.WriteFile(wfPath, wf, 0o644)
	doc, err := workflow.LoadFile(wfPath)
	if err != nil {
		t.Fatal(err)
	}
	ws := filepath.Join(dir, "ws")
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	before, err := preview.FromArtifact(context.Background(), ws, "sku_sales", res.Report.RunID, "sales", "out", 100)
	if err != nil {
		t.Fatal(err)
	}
	// overwrite source so a live re-read would change results
	if err := os.WriteFile(filepath.Join(dataDir, "orders.csv"), []byte("order_id,sku,quantity,unit_price,order_date\n1,ZZZ,1,1.0000,2026-01-01\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	after, err := preview.FromArtifact(context.Background(), ws, "sku_sales", res.Report.RunID, "sales", "out", 100)
	if err != nil {
		t.Fatal(err)
	}
	b1, _ := json.Marshal(before.Rows)
	b2, _ := json.Marshal(after.Rows)
	if string(b1) != string(b2) {
		t.Fatalf("historical preview changed after source edit")
	}
	for _, row := range after.Rows {
		if sku, ok := row["sku"].(string); ok && sku == "ZZZ" {
			t.Fatal("historical preview must not read the updated source")
		}
	}
}

func TestRetentionNMKPinAndIdempotentPrune(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	if err := testnodes.Register(reg); err != nil {
		t.Fatal(err)
	}
	// A tiny test-node workflow for many cheap runs, with keep_success=2, keep_failure=1
	raw := `{
	  "version":1,"workflow_id":"keep_demo","execution":{"mode":"debug"},
	  "retention":{"success":{"keep_runs":2},"failure":{"keep_runs":1},"canceled":{"keep_runs":0}},
	  "nodes":[
	    {"id":"src","type":"test.rows","version":1,"config":{"columns":[{"name":"x","type":"INTEGER"}],"rows":[[1]]}},
	    {"id":"out","type":"test.sink","version":1,"config":{"fail":false}}
	  ],
	  "edges":[{"source":"src","source_port":"out","target":"out","target_port":"in"}]
	}`
	okDoc, err := workflow.Load(bytes.NewReader([]byte(raw)))
	if err != nil {
		t.Fatal(err)
	}
	failRaw := `{
	  "version":1,"workflow_id":"keep_demo","execution":{"mode":"debug"},
	  "retention":{"success":{"keep_runs":2},"failure":{"keep_runs":1},"canceled":{"keep_runs":0}},
	  "nodes":[
	    {"id":"src","type":"test.rows","version":1,"config":{"columns":[{"name":"x","type":"INTEGER"}],"rows":[[1]]}},
	    {"id":"out","type":"test.sink","version":1,"config":{"fail":true}}
	  ],
	  "edges":[{"source":"src","source_port":"out","target":"out","target_port":"in"}]
	}`
	failDoc, err := workflow.Load(bytes.NewReader([]byte(failRaw)))
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	var successIDs []string
	for i := 0; i < 3; i++ {
		res, err := executor.Run(context.Background(), okDoc, executor.Options{Registry: reg, Workspace: ws})
		if err != nil {
			t.Fatal(err)
		}
		successIDs = append(successIDs, res.Report.RunID)
	}
	var failIDs []string
	for i := 0; i < 2; i++ {
		res, err := executor.Run(context.Background(), failDoc, executor.Options{Registry: reg, Workspace: ws})
		if err == nil {
			t.Fatal("expected fail")
		}
		failIDs = append(failIDs, res.Report.RunID)
	}
	// pin the oldest success, which would otherwise be pruned (keep 2 of 3)
	oldest := successIDs[0]
	if err := artifact.SetPinned(artifact.RunDir(ws, "keep_demo", oldest), true); err != nil {
		t.Fatal(err)
	}
	plan, err := retention.BuildPlan(retention.Options{Workspace: ws, WorkflowID: "keep_demo", Retention: workflow.Retention{
		Success:  workflow.KeepPolicy{KeepRuns: intPtr(2)},
		Failure:  workflow.KeepPolicy{KeepRuns: intPtr(1)},
		Canceled: workflow.KeepPolicy{KeepRuns: intPtr(0)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	keepOldest := false
	dropFirstFail := false
	for _, c := range plan.Candidates {
		if c.RunID == oldest && c.Pinned && c.Keep {
			keepOldest = true
		}
		if c.RunID == failIDs[0] && !c.Keep {
			dropFirstFail = true
		}
	}
	if !keepOldest {
		t.Fatalf("pinned oldest success must be kept: %+v", plan.Candidates)
	}
	if !dropFirstFail {
		t.Fatalf("oldest failure should be prunable when keep_failure=1: %+v", plan.Candidates)
	}
	n, err := retention.Apply(plan)
	if err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		t.Fatal("expected some runs to be pruned")
	}
	// artifacts of oldest pinned success remain; report of pruned failure remains
	if _, err := os.Stat(filepath.Join(artifact.RunDir(ws, "keep_demo", oldest), "nodes", "src", "out.parquet")); err != nil {
		t.Fatalf("pinned artifacts missing: %v", err)
	}
	if _, err := os.Stat(artifact.ReportPath(ws, "keep_demo", failIDs[0])); err != nil {
		t.Fatalf("run record should remain: %v", err)
	}
	if _, err := os.Stat(filepath.Join(artifact.RunDir(ws, "keep_demo", failIDs[0]), "nodes")); !os.IsNotExist(err) {
		// nodes dir may exist but be empty; either is ok if parquet is gone
		if _, err2 := os.Stat(filepath.Join(artifact.RunDir(ws, "keep_demo", failIDs[0]), "nodes", "src", "out.parquet")); !os.IsNotExist(err2) {
			t.Fatalf("pruned parquet still present")
		}
	}
	// idempotent
	n2, err := retention.Apply(plan)
	if err != nil {
		t.Fatal(err)
	}
	if n2 != n && n2 != 0 {
		// Apply will try to clean the same candidates again; should succeed idempotently
	}
	_, err = retention.Apply(plan)
	if err != nil {
		t.Fatalf("idempotent prune failed: %v", err)
	}
	// expired historical preview
	if _, err := preview.FromArtifact(context.Background(), ws, "keep_demo", failIDs[0], "src", "out", 10); err == nil {
		t.Fatal("expected expired/missing historical preview error")
	}
}

func intPtr(v int) *int { return &v }
