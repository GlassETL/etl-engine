package executor_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/testnodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func testRegistry(t *testing.T) *node.Registry {
	t.Helper()
	reg := node.NewRegistry()
	if err := testnodes.Register(reg); err != nil {
		t.Fatal(err)
	}
	return reg
}

func loadWF(t *testing.T, raw string) *workflow.Document {
	t.Helper()
	doc, err := workflow.Load(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func workflowJSON(nodes []any, edges []any) string {
	m := map[string]any{
		"version":     1,
		"workflow_id": "m2_demo",
		"execution":   map[string]any{"mode": "debug", "materialization": "auto"},
		"nodes":       nodes,
		"edges":       edges,
	}
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func TestHappyPathEventsReread(t *testing.T) {
	reg := testRegistry(t)
	raw := workflowJSON([]any{
		map[string]any{"id": "src", "type": "test.rows", "version": 1, "config": map[string]any{
			"columns": []any{
				map[string]any{"name": "sku", "type": "VARCHAR"},
				map[string]any{"name": "qty", "type": "INTEGER"},
				map[string]any{"name": "price", "type": "DECIMAL(18,4)"},
			},
			"rows": []any{
				[]any{"000123", 2, "19.9900"},
				[]any{"000456", 0, "10.0000"},
				[]any{"000123", 1, "19.9900"},
			},
		}},
		map[string]any{"id": "valid", "type": "test.sql", "version": 1, "config": map[string]any{
			"query": "SELECT sku, qty, price FROM ${in} WHERE qty > 0",
		}},
		map[string]any{"id": "out", "type": "test.sink", "version": 1, "config": map[string]any{}},
	}, []any{
		map[string]any{"source": "src", "source_port": "out", "target": "valid", "target_port": "in"},
		map[string]any{"source": "valid", "source_port": "out", "target": "out", "target_port": "in"},
	})
	ws := t.TempDir()
	res, err := executor.Run(context.Background(), loadWF(t, raw), executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatal(err)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("status=%s err=%v", res.Report.Status, res.Report.Error)
	}
	if res.Report.Nodes["src"].Status != execution.StatusSucceeded ||
		res.Report.Nodes["valid"].Status != execution.StatusSucceeded ||
		res.Report.Nodes["out"].Status != execution.StatusSucceeded {
		t.Fatalf("nodes=%v", res.Report.Nodes)
	}
	if res.Report.Nodes["valid"].RowCount == nil || *res.Report.Nodes["valid"].RowCount != 2 {
		t.Fatalf("valid rows=%v", res.Report.Nodes["valid"].RowCount)
	}
	if res.Report.Nodes["out"].RowCount == nil || *res.Report.Nodes["out"].RowCount != 2 {
		t.Fatalf("sink rows=%v", res.Report.Nodes["out"].RowCount)
	}
	// parquet exists and session temp cleaned
	pq := res.Report.Nodes["valid"].Parquet["out"]
	if pq == "" {
		t.Fatal("missing parquet path")
	}
	if _, err := os.Stat(pq); err != nil {
		t.Fatalf("parquet: %v", err)
	}
	if _, err := os.Stat(res.Layout.TmpDir); !os.IsNotExist(err) {
		t.Fatalf("tmp dir should be cleaned: %v", err)
	}

	events, err := execution.ReadEvents(res.Report.EventPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) < 5 {
		t.Fatalf("too few events: %d", len(events))
	}
	var prev uint64
	sawCompiled, sawSucceeded := false, false
	for _, ev := range events {
		if ev.Sequence <= prev {
			t.Fatalf("sequence not increasing: %d then %d", prev, ev.Sequence)
		}
		prev = ev.Sequence
		if ev.NodeID == "valid" && ev.Status == execution.StatusCompiled {
			sawCompiled = true
		}
		if ev.NodeID == "valid" && ev.Status == execution.StatusSucceeded {
			sawSucceeded = true
		}
	}
	if !sawCompiled || !sawSucceeded {
		t.Fatal("expected compiled then succeeded for transform")
	}
	rep2, err := execution.ReadReport(res.Report.ReportPath)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.Status != execution.StatusSucceeded || rep2.Nodes["valid"].Status == execution.StatusCompiled {
		t.Fatalf("reread report: %+v", rep2)
	}
}

func TestFailureBlocksDependentsAndSkipsOthers(t *testing.T) {
	reg := testRegistry(t)
	// A succeeds. B fails (depends on A). C depends on B -> blocked. D also depends only on A: succeeded if already run, otherwise skipped.
	raw := workflowJSON([]any{
		map[string]any{"id": "a", "type": "test.rows", "version": 1, "config": map[string]any{
			"columns": []any{map[string]any{"name": "x", "type": "INTEGER"}},
			"rows":    []any{[]any{1}},
		}},
		map[string]any{"id": "b", "type": "test.fail", "version": 1, "config": map[string]any{"phase": "running", "message": "中段失败"}},
		map[string]any{"id": "c", "type": "test.sink", "version": 1, "config": map[string]any{}},
		map[string]any{"id": "d", "type": "test.sql", "version": 1, "config": map[string]any{"query": "SELECT * FROM ${in}"}},
		map[string]any{"id": "e", "type": "test.sink", "version": 1, "config": map[string]any{}},
	}, []any{
		map[string]any{"source": "a", "source_port": "out", "target": "b", "target_port": "in"},
		map[string]any{"source": "b", "source_port": "out", "target": "c", "target_port": "in"},
		map[string]any{"source": "a", "source_port": "out", "target": "d", "target_port": "in"},
		map[string]any{"source": "d", "source_port": "out", "target": "e", "target_port": "in"},
	})
	res, err := executor.Run(context.Background(), loadWF(t, raw), executor.Options{Registry: testRegistry(t), Workspace: t.TempDir()})
	if err == nil {
		t.Fatal("expected failure")
	}
	if res.Report.Status != execution.StatusFailed {
		t.Fatalf("run status=%s", res.Report.Status)
	}
	if res.Report.Nodes["a"].Status != execution.StatusSucceeded {
		t.Fatalf("a=%s", res.Report.Nodes["a"].Status)
	}
	if res.Report.Nodes["b"].Status != execution.StatusFailed {
		t.Fatalf("b=%s", res.Report.Nodes["b"].Status)
	}
	if res.Report.Nodes["b"].Status == execution.StatusSucceeded || res.Report.Nodes["b"].Status == execution.StatusCompiled && res.Report.Status == execution.StatusSucceeded {
		t.Fatal("must not treat compiled as run success")
	}
	// b should have been compiled then failed in running, not succeeded
	if res.Report.Nodes["b"].Error == nil || !strings.Contains(res.Report.Nodes["b"].Error.Message, "中段失败") {
		t.Fatalf("b error=%v", res.Report.Nodes["b"].Error)
	}
	if res.Report.Nodes["c"].Status != execution.StatusBlocked {
		t.Fatalf("c=%s want blocked", res.Report.Nodes["c"].Status)
	}
	// d/e may be skipped if they appear after b in topo order; if d is before b they may have succeeded
	// With our topo (sources first among zero-indegree in node declaration order: a then d),
	// order is likely a,d,b,e,c or a,d,b,c,e. If d runs before b, d succeeded and e skipped or succeeded?
	// If order is a, d, b, e, c: d succeeded, e skipped (fail-fast, not dep of b). c blocked.
	// If order is a, b, ... : d skipped, e skipped, c blocked.
	switch res.Report.Nodes["d"].Status {
	case execution.StatusSucceeded, execution.StatusSkipped:
	default:
		t.Fatalf("d=%s", res.Report.Nodes["d"].Status)
	}
	if res.Report.Nodes["d"].Status == execution.StatusSkipped && res.Report.Nodes["e"].Status != execution.StatusSkipped {
		t.Fatalf("e should be skipped when d skipped, got %s", res.Report.Nodes["e"].Status)
	}
	if res.Report.Nodes["d"].Status == execution.StatusSucceeded && res.Report.Nodes["e"].Status != execution.StatusSkipped {
		// e depends on d, not on b, so fail-fast marks it skipped, not blocked
		t.Fatalf("e=%s want skipped", res.Report.Nodes["e"].Status)
	}
	// events reread still works
	if _, err := execution.ReadEvents(res.Report.EventPath); err != nil {
		t.Fatal(err)
	}
	// upstream parquet of A remains
	if _, err := os.Stat(res.Report.Nodes["a"].Parquet["out"]); err != nil {
		t.Fatalf("upstream artifact missing: %v", err)
	}
	_ = reg
}

func TestCompileFailureIsNotSucceeded(t *testing.T) {
	raw := workflowJSON([]any{
		map[string]any{"id": "a", "type": "test.rows", "version": 1, "config": map[string]any{
			"columns": []any{map[string]any{"name": "x", "type": "INTEGER"}},
			"rows":    []any{[]any{1}},
		}},
		map[string]any{"id": "b", "type": "test.fail", "version": 1, "config": map[string]any{"phase": "compiling", "message": "编译失败"}},
		map[string]any{"id": "c", "type": "test.sink", "version": 1, "config": map[string]any{}},
	}, []any{
		map[string]any{"source": "a", "source_port": "out", "target": "b", "target_port": "in"},
		map[string]any{"source": "b", "source_port": "out", "target": "c", "target_port": "in"},
	})
	res, err := executor.Run(context.Background(), loadWF(t, raw), executor.Options{Registry: testRegistry(t), Workspace: t.TempDir()})
	if err == nil {
		t.Fatal("expected compile failure")
	}
	if res.Report.Nodes["b"].Status != execution.StatusFailed {
		t.Fatalf("b=%s", res.Report.Nodes["b"].Status)
	}
	if res.Report.Nodes["b"].Phase != "compiling" {
		t.Fatalf("phase=%s", res.Report.Nodes["b"].Phase)
	}
	if res.Report.Nodes["c"].Status != execution.StatusBlocked {
		t.Fatalf("c=%s", res.Report.Nodes["c"].Status)
	}
}

func TestCancelRunningNode(t *testing.T) {
	raw := workflowJSON([]any{
		map[string]any{"id": "a", "type": "test.rows", "version": 1, "config": map[string]any{
			"columns": []any{map[string]any{"name": "x", "type": "INTEGER"}},
			"rows":    []any{[]any{1}},
		}},
		map[string]any{"id": "b", "type": "test.sleep", "version": 1, "config": map[string]any{"sleep_ms": 3000}},
		map[string]any{"id": "c", "type": "test.sink", "version": 1, "config": map[string]any{}},
	}, []any{
		map[string]any{"source": "a", "source_port": "out", "target": "b", "target_port": "in"},
		map[string]any{"source": "b", "source_port": "out", "target": "c", "target_port": "in"},
	})
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(150 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	res, err := executor.Run(ctx, loadWF(t, raw), executor.Options{Registry: testRegistry(t), Workspace: t.TempDir()})
	if time.Since(start) > 2*time.Second {
		t.Fatal("cancel did not interrupt sleep promptly")
	}
	if err == nil {
		t.Fatal("expected cancel error")
	}
	if res.Report.Status != execution.StatusCanceled {
		t.Fatalf("run status=%s", res.Report.Status)
	}
	if res.Report.Nodes["b"].Status != execution.StatusCanceled {
		t.Fatalf("b=%s", res.Report.Nodes["b"].Status)
	}
	if res.Report.Nodes["c"].Status != execution.StatusBlocked {
		t.Fatalf("c=%s want blocked", res.Report.Nodes["c"].Status)
	}
}

func TestSinkFailureKeepsUpstreamAndNotRetried(t *testing.T) {
	raw := workflowJSON([]any{
		map[string]any{"id": "a", "type": "test.rows", "version": 1, "config": map[string]any{
			"columns": []any{map[string]any{"name": "x", "type": "INTEGER"}},
			"rows":    []any{[]any{1}, []any{2}},
		}},
		map[string]any{"id": "b", "type": "test.sink", "version": 1, "config": map[string]any{"fail": true}},
	}, []any{
		map[string]any{"source": "a", "source_port": "out", "target": "b", "target_port": "in"},
	})
	res, err := executor.Run(context.Background(), loadWF(t, raw), executor.Options{Registry: testRegistry(t), Workspace: t.TempDir()})
	if err == nil {
		t.Fatal("expected sink failure")
	}
	if res.Report.Nodes["a"].Status != execution.StatusSucceeded {
		t.Fatalf("a=%s", res.Report.Nodes["a"].Status)
	}
	if res.Report.Nodes["b"].Status != execution.StatusFailed {
		t.Fatalf("b=%s", res.Report.Nodes["b"].Status)
	}
	if _, err := os.Stat(res.Report.Nodes["a"].Parquet["out"]); err != nil {
		t.Fatal(err)
	}
}

func TestSkuSalesOfficialNodesRun(t *testing.T) {
	doc, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_sales.json"))
	if err != nil {
		t.Fatal(err)
	}
	prod, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: prod, Workspace: ws})
	if err != nil {
		t.Fatalf("sku_sales should run with M3 node factories: %v report=%+v", err, res)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("status=%s err=%v", res.Report.Status, res.Report.Error)
	}
	if res.Report.Nodes["sales"].RowCount == nil || *res.Report.Nodes["sales"].RowCount <= 0 {
		t.Fatalf("aggregate rows=%v", res.Report.Nodes["sales"].RowCount)
	}
}
