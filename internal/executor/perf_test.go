package executor_test

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

type perfPoint struct {
	Rows       int     `json:"rows"`
	DurationMS int64   `json:"duration_ms"`
	RSSBytes   uint64  `json:"rss_bytes,omitempty"`
	Throughput float64 `json:"rows_per_sec"`
	Status     string  `json:"status"`
}

func TestM6PerformanceFilterAggregate(t *testing.T) {
	if testing.Short() {
		t.Skip("short 模式跳过性能测试")
	}
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	sizes := []int{10_000, 100_000, 1_000_000}
	var points []perfPoint
	for _, n := range sizes {
		dir := t.TempDir()
		csvPath := filepath.Join(dir, "data", "rows.csv")
		if err := os.MkdirAll(filepath.Dir(csvPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := writePerfCSV(csvPath, n); err != nil {
			t.Fatal(err)
		}
		wf := fmt.Sprintf(`{
		  "version":1,"workflow_id":"perf_%d","execution":{"mode":"debug"},
		  "nodes":[
		    {"id":"src","type":"source.csv","version":1,"config":{"path":"data/rows.csv","header":true,
		      "columns":[{"name":"sku","type":"VARCHAR"},{"name":"quantity","type":"INTEGER"},{"name":"amount","type":"DECIMAL(18,4)"}]}},
		    {"id":"flt","type":"transform.filter","version":1,"config":{"condition":{"field":"quantity","operator":"gt","value":0}}},
		    {"id":"agg","type":"transform.aggregate","version":1,"config":{"group_by":["sku"],"aggregations":[{"field":"amount","function":"sum","alias":"total"}]}}
		  ],
		  "edges":[
		    {"source":"src","source_port":"out","target":"flt","target_port":"in"},
		    {"source":"flt","source_port":"out","target":"agg","target_port":"in"}
		  ]
		}`, n)
		if err := os.WriteFile(filepath.Join(dir, "wf.json"), []byte(wf), 0o644); err != nil {
			t.Fatal(err)
		}
		doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
		if err != nil {
			t.Fatal(err)
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		start := time.Now()
		res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: filepath.Join(dir, "ws")})
		elapsed := time.Since(start)
		runtime.ReadMemStats(&ms)
		pt := perfPoint{Rows: n, DurationMS: elapsed.Milliseconds(), RSSBytes: ms.Sys, Status: "failed"}
		if err == nil && res != nil && res.Report != nil {
			pt.Status = res.Report.Status
		}
		if elapsed.Seconds() > 0 {
			pt.Throughput = float64(n) / elapsed.Seconds()
		}
		points = append(points, pt)
		if err != nil {
			t.Fatalf("%d rows: %v", n, err)
		}
		t.Logf("rows=%d duration_ms=%d rows_per_sec=%.1f sys_bytes=%d status=%s", n, pt.DurationMS, pt.Throughput, pt.RSSBytes, pt.Status)
	}
	out := filepath.Join("..", "..", "docs", "reports", "m6-perf.json")
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err == nil {
		data, _ := json.MarshalIndent(map[string]any{
			"title":       "M6 debug-mode filter+aggregate performance",
			"recorded_at": time.Now().Format(time.RFC3339),
			"goos":        runtime.GOOS,
			"goarch":      runtime.GOARCH,
			"go_version":  runtime.Version(),
			"note":        "Real timings from TestM6PerformanceFilterAggregate. Not extrapolated. 10M/100M not run.",
			"points":      points,
		}, "", "  ")
		_ = os.WriteFile(out, append(data, '\n'), 0o644)
	}
}

func writePerfCSV(path string, n int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	_ = w.Write([]string{"sku", "quantity", "amount"})
	for i := 0; i < n; i++ {
		sku := fmt.Sprintf("%06d", i%50)
		qty := (i % 5) + 1
		// integer cents as decimal string, no float
		amt := fmt.Sprintf("%d.0000", qty)
		if err := w.Write([]string{sku, fmt.Sprintf("%d", qty), amt}); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
