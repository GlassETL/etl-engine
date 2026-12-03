package duckdb_test

import (
	"context"
	"testing"
	"time"

	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
)

func TestSessionMaterializeDescribeAndCancel(t *testing.T) {
	ctx := context.Background()
	sess, err := eng.Open(ctx, eng.Config{WorkDir: t.TempDir(), Threads: 2, MemoryLimit: "512MB", MaxTempSize: "1GB"})
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()
	if err := sess.CreateTableAs(ctx, "t", "nums", "SELECT 1 AS n, CAST('1.2500' AS DECIMAL(18,4)) AS amt"); err != nil {
		t.Fatal(err)
	}
	schema, err := sess.DescribeTable(ctx, "t", "nums")
	if err != nil {
		t.Fatal(err)
	}
	if len(schema.Fields) != 2 {
		t.Fatalf("fields=%v", schema.Fields)
	}
	n, err := sess.Count(ctx, "t", "nums")
	if err != nil || n == nil || *n != 1 {
		t.Fatalf("count=%v err=%v", n, err)
	}
	dest := t.TempDir() + "/nums.parquet"
	if err := sess.CopyToParquet(ctx, "t", "nums", dest, "zstd"); err != nil {
		t.Fatal(err)
	}

	cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	err = sess.Exec(cctx, "t", "slow", "SELECT SUM(i) FROM range(100000000) t(i)")
	if err == nil {
		t.Fatal("expected cancel or timeout")
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sess.Close(); err != nil {
		t.Fatal(err)
	}
}
