package executor_test

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/checkpoint"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/retention"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func copyAllocExample(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	src := filepath.Join("..", "..", "examples")
	_ = os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	for _, name := range []string{"sku_allocation.json", "data/fees.csv", "data/dept_weights.csv"} {
		in, err := os.Open(filepath.Join(src, name))
		if err != nil {
			t.Fatal(err)
		}
		outPath := filepath.Join(dir, name)
		_ = os.MkdirAll(filepath.Dir(outPath), 0o755)
		out, err := os.Create(outPath)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.Copy(out, in); err != nil {
			t.Fatal(err)
		}
		_ = in.Close()
		_ = out.Close()
	}
	return filepath.Join(dir, "sku_allocation.json")
}

func TestResumeFromAllocationReusesUpstreamSnapshots(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	wfPath := copyAllocExample(t)
	doc, err := workflow.LoadFile(wfPath)
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	parent, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(filepath.Dir(wfPath), "data", "fees.csv"), []byte("fee_id,currency,amount\nF999,CNY,1.00\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(context.Background(), doc, executor.Options{
		Registry:  reg,
		Workspace: ws,
		Resume:    &checkpoint.Request{ParentRunID: parent.Report.RunID, Workspace: ws, FromNode: "alloc"},
	})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if res.Report.ParentRunID != parent.Report.RunID || res.Report.RunID == parent.Report.RunID {
		t.Fatalf("parent=%s new=%s", res.Report.ParentRunID, res.Report.RunID)
	}
	if res.Report.Nodes["fees"].Phase != "restored" || res.Report.Nodes["weights"].Phase != "restored" {
		t.Fatalf("upstream not restored: %+v", res.Report.Nodes["fees"])
	}
	if *res.Report.Nodes["out_csv"].RowCount != 11 {
		t.Fatalf("resume should keep parent snapshot (11 rows), got %d", *res.Report.Nodes["out_csv"].RowCount)
	}
}

func TestResumeRejectsChangedUpstreamConfig(t *testing.T) {
	reg, _ := builtin.NewRegistry()
	doc, err := workflow.LoadFile(copyAllocExample(t))
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	parent, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	for i := range doc.Workflow.Nodes {
		if doc.Workflow.Nodes[i].ID == "fees" {
			doc.Workflow.Nodes[i].Config = []byte(`{"path":"data/fees.csv","header":false}`)
		}
	}
	_, err = executor.Run(context.Background(), doc, executor.Options{
		Registry: reg, Workspace: ws,
		Resume: &checkpoint.Request{ParentRunID: parent.Report.RunID, Workspace: ws, FromNode: "alloc"},
	})
	if err == nil {
		t.Fatal("expected resume to reject changed upstream config")
	}
}

func TestResumeProtectsParentFromPrune(t *testing.T) {
	reg, _ := builtin.NewRegistry()
	dir := t.TempDir()
	src := filepath.Join("..", "..", "examples")
	_ = os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	in, _ := os.Open(filepath.Join(src, "sku_json.json"))
	out, _ := os.Create(filepath.Join(dir, "sku_json.json"))
	_, _ = io.Copy(out, in)
	_ = in.Close()
	_ = out.Close()
	in, _ = os.Open(filepath.Join(src, "data", "orders.json"))
	out, _ = os.Create(filepath.Join(dir, "data", "orders.json"))
	_, _ = io.Copy(out, in)
	_ = in.Close()
	_ = out.Close()
	doc, err := workflow.LoadFile(filepath.Join(dir, "sku_json.json"))
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	parent, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.AddReference(parent.Layout.RunDir, "child-run"); err != nil {
		t.Fatal(err)
	}
	zero := 0
	plan, err := retention.BuildPlan(retention.Options{
		Workspace:  ws,
		WorkflowID: "sku_json",
		Retention: workflow.Retention{
			Success:  workflow.KeepPolicy{KeepRuns: &zero},
			Failure:  workflow.KeepPolicy{KeepRuns: &zero},
			Canceled: workflow.KeepPolicy{KeepRuns: &zero},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range plan.Candidates {
		if c.RunID == parent.Report.RunID && !c.Keep {
			t.Fatalf("referenced parent must be kept, reason=%s", c.Reason)
		}
	}
	_ = checkpoint.RemoveReference(parent.Layout.RunDir, "child-run")
}

func TestCustomSQLDisabledByDefault(t *testing.T) {
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "data", "a.csv"), []byte("sku,qty\n000111,1\n"), 0o644)
	raw := `{
	  "version":1,"workflow_id":"sql_off","execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"a","type":"source.csv","version":1,"config":{"path":"data/a.csv","header":true}},
	    {"id":"s","type":"transform.sql","version":1,"config":{"sql":"SELECT * FROM input"}}
	  ],
	  "edges":[{"source":"a","source_port":"out","target":"s","target_port":"in"}]
	}`
	_ = os.WriteFile(filepath.Join(dir, "wf.json"), []byte(raw), 0o644)
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg, _ := builtin.NewRegistry()
	_, err = executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir()})
	if err == nil {
		t.Fatal("sql should be disabled by default")
	}
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir(), AllowSQL: true})
	if err != nil {
		t.Fatalf("allow-sql: %v", err)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("status=%s", res.Report.Status)
	}
}
