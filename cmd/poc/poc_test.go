package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sampleCSV(t *testing.T) string {
	t.Helper()
	// Resolve from the module root so `go test ./cmd/poc` works from any cwd.
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	candidates := []string{
		filepath.Join(dir, "examples", "data", "orders.csv"),
		filepath.Join(dir, "..", "..", "examples", "data", "orders.csv"),
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			abs, err := filepath.Abs(p)
			if err != nil {
				t.Fatal(err)
			}
			return abs
		}
	}
	t.Fatalf("orders.csv not found from %s", dir)
	return ""
}

func testSession(t *testing.T) (*Session, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	sess, err := OpenSession(ctx, SessionConfig{WorkDir: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenSession: %v", err)
	}
	t.Cleanup(func() { _ = sess.Close() })
	return sess, ctx
}

func TestCSVToParquet(t *testing.T) {
	sess, ctx := testSession(t)
	out := filepath.Join(t.TempDir(), "sales.parquet")
	rows, _, err := RunCSVToParquet(ctx, sess, sampleCSV(t), out)
	if err != nil {
		t.Fatalf("RunCSVToParquet: %v", err)
	}
	if err := compareSales(rows, ExpectedSalesFromSample()); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(out)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() == 0 {
		t.Fatal("parquet file is empty")
	}
}

func TestDedicatedConnectionTempTable(t *testing.T) {
	sess, ctx := testSession(t)
	res := VerifyDedicatedConnection(ctx, sess)
	if !res.Passed {
		t.Fatalf("%s: %s", res.Name, res.Error)
	}
}

func TestAppenderDecimal(t *testing.T) {
	sess, ctx := testSession(t)
	res := VerifyAppenderDecimal(ctx, sess)
	if !res.Passed {
		t.Fatalf("%s: %s", res.Name, res.Error)
	}
}

func TestDecimalDivisionParquet(t *testing.T) {
	sess, ctx := testSession(t)
	res := VerifyDecimalDivision(ctx, sess, t.TempDir())
	if !res.Passed {
		t.Fatalf("%s: %s", res.Name, res.Error)
	}
}

func TestCancelAndRelease(t *testing.T) {
	sess, ctx := testSession(t)
	res := VerifyCancelAndRelease(ctx, sess)
	if !res.Passed {
		t.Fatalf("%s: %s", res.Name, res.Error)
	}
}

func TestTwoNodeMaterializeAndFault(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	res := VerifyTwoNodeMaterialization(ctx, sampleCSV(t), t.TempDir())
	if !res.Check.Passed {
		t.Fatalf("%s: %s", res.Check.Name, res.Check.Error)
	}
	if res.Node2Error == "" {
		t.Fatal("expected a real node 2 error")
	}
	if !strings.Contains(res.Node2Error, "node=sink.parquet") {
		t.Fatalf("error missing node context: %s", res.Node2Error)
	}
	if !res.ReopenAfterClose {
		t.Fatal("node 1 parquet was not re-read after session close")
	}
	if res.ReopenRows != len(ExpectedSalesFromSample()) {
		t.Fatalf("reopen rows=%d", res.ReopenRows)
	}
	if _, err := os.Stat(res.Node1Parquet); err != nil {
		t.Fatal(err)
	}
}

func TestClickHouseBoundedBatch(t *testing.T) {
	addr := os.Getenv("ETL_CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cfg := ClickHouseConfig{
		Addr:       addr,
		User:       envOr("ETL_CLICKHOUSE_USER", "default"),
		Password:   firstEnv("CH_PASSWORD", "ETL_CLICKHOUSE_PASSWORD"),
		Database:   envOr("ETL_CLICKHOUSE_DATABASE", "etl_poc"),
		BatchRows:  10_000,
		BatchBytes: defaultBatchBytes,
	}
	conn, err := OpenClickHouse(ctx, cfg)
	if err != nil {
		t.Skipf("ClickHouse not reachable at %s: %v", addr, err)
	}
	defer conn.Close()

	if err := preparePoCTable(ctx, conn, cfg.Database, "m0_sku_sales_test"); err != nil {
		t.Fatal(err)
	}
	payload := ExpandSales(ExpectedSalesFromSample(), 25000)
	runID := newRunID()
	fqn := cfg.Database + ".m0_sku_sales_test"
	write, err := BoundedBatchInsert(ctx, conn, fqn, runID, payload, cfg.BatchRows, cfg.BatchBytes)
	if err != nil {
		t.Fatalf("BoundedBatchInsert: %v", err)
	}
	if write.ConfirmedRows != len(payload) {
		t.Fatalf("confirmed %d, want %d (batches=%d uncertain=%v)", write.ConfirmedRows, len(payload), len(write.Batches), write.UncertainExists)
	}
	if len(write.Batches) < 2 {
		t.Fatalf("expected at least 2 batches to exercise the 10k row bound, got %d", len(write.Batches))
	}
	got, err := readClickHouseSales(ctx, conn, fqn, runID)
	if err != nil {
		t.Fatal(err)
	}
	sortSales(got)
	sortSales(payload)
	if err := compareSales(got, payload); err != nil {
		t.Fatal(err)
	}
}

func TestOpErrorContext(t *testing.T) {
	err := opErr("sink.parquet", "copy_parquet", os.ErrNotExist)
	if !strings.Contains(err.Error(), "node=sink.parquet") || !strings.Contains(err.Error(), "op=copy_parquet") {
		t.Fatalf("missing context: %v", err)
	}
}
