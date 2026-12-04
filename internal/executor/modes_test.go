package executor_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func TestOptimizedAndHybridSkipIntermediateParquet(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	src := filepath.Join("..", "..", "examples", "sku_sales.json")
	debugDoc, err := workflow.LoadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	debugRes, err := executor.Run(context.Background(), debugDoc, executor.Options{
		Registry: reg, Workspace: t.TempDir(), WorkflowDir: debugDoc.SourceDir,
	})
	if err != nil {
		t.Fatalf("debug: %v", err)
	}

	for _, mode := range []string{"optimized", "hybrid"} {
		d, err := workflow.LoadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		d.Workflow.Execution.Mode = mode
		ws := t.TempDir()
		res, err := executor.Run(context.Background(), d, executor.Options{
			Registry: reg, Workspace: ws, WorkflowDir: d.SourceDir,
		})
		if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
		if res.Report.Status != "succeeded" {
			t.Fatalf("%s status=%s err=%v", mode, res.Report.Status, res.Report.Error)
		}
		if res.Report.Mode != mode {
			t.Fatalf("mode field=%s want %s", res.Report.Mode, mode)
		}
		dbg := debugRes.Report.Nodes["output"].RowCount
		got := res.Report.Nodes["output"].RowCount
		if dbg == nil || got == nil || *dbg != *got {
			t.Fatalf("%s output rows=%v debug=%v", mode, got, dbg)
		}
		// Intermediate filter should not be forced to keep a parquet in optimized/hybrid.
		valid := res.Report.Nodes["valid"]
		sales := res.Report.Nodes["sales"]
		if sales.Parquet["out"] == "" {
			t.Fatalf("%s expected parquet at the sink input node sales, got %+v", mode, sales)
		}
		if _, err := os.Stat(sales.Parquet["out"]); err != nil {
			t.Fatalf("%s sales parquet missing: %v", mode, err)
		}
		if valid.Parquet["out"] != "" {
			t.Fatalf("%s unexpected intermediate parquet on valid: %s", mode, valid.Parquet["out"])
		}
		if valid.SegmentID == "" || sales.SegmentID == "" {
			t.Fatalf("%s missing segment_id valid=%q sales=%q", mode, valid.SegmentID, sales.SegmentID)
		}
	}
}
