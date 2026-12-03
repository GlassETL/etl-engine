package nodes_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/shopspring/decimal"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func clickhouseAvailable(t *testing.T) (string, bool) {
	t.Helper()
	addr := os.Getenv("ETL_CLICKHOUSE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:9000"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:        []string{addr},
		Auth:        clickhouse.Auth{Database: "default", Username: envOr("ETL_CLICKHOUSE_USER", "default"), Password: os.Getenv("CH_PASSWORD")},
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		return addr, false
	}
	defer conn.Close()
	if err := conn.Ping(ctx); err != nil {
		return addr, false
	}
	return addr, true
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func TestClickHouseSinkPrecisionAndNoRetryReport(t *testing.T) {
	addr, ok := clickhouseAvailable(t)
	if !ok {
		t.Skip("ClickHouse 不可用：请启动官方单二进制或 Compose，并设置 ETL_CLICKHOUSE_ADDR 后重跑。本测试未用 Mock 冒充集成成功。")
	}
	ctx := context.Background()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{Database: "default", Username: envOr("ETL_CLICKHOUSE_USER", "default"), Password: os.Getenv("CH_PASSWORD")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS etl_m4"); err != nil {
		t.Fatal(err)
	}
	if err := conn.Exec(ctx, "DROP TABLE IF EXISTS etl_m4.sku_sales"); err != nil {
		t.Fatal(err)
	}
	ddl := `
CREATE TABLE etl_m4.sku_sales (
    sku String,
    sales_qty Int64,
    sales_amount Decimal(18, 4),
    run_id String
) ENGINE = MergeTree
ORDER BY (run_id, sku)`
	if err := conn.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}

	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_sales_ch.json"))
	if err != nil {
		t.Fatal(err)
	}
	host, port := "127.0.0.1", 9000
	fmt.Sscanf(addr, "%s:%d", &host, &port)
	// parse addr properly
	if i := lastColon(addr); i > 0 {
		host = addr[:i]
		fmt.Sscanf(addr[i+1:], "%d", &port)
	}
	conns := map[string]connection.Resolved{
		"warehouse": {ID: "warehouse", Config: connection.Config{Type: "clickhouse", Host: host, Port: port, Database: "etl_m4", Username: envOr("ETL_CLICKHOUSE_USER", "default")}, Password: os.Getenv("CH_PASSWORD")},
	}
	ws := t.TempDir()
	res, err := executor.Run(ctx, doc, executor.Options{Registry: reg, Workspace: ws, Connections: conns})
	if err != nil {
		t.Fatalf("run: %v report=%v", err, res)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("status=%s err=%v", res.Report.Status, res.Report.Error)
	}
	out := res.Report.Nodes["output"]
	if out.Status != execution.StatusSucceeded || out.RowCount == nil || *out.RowCount != 5 {
		t.Fatalf("sink state=%+v", out)
	}
	// upstream artifact kept
	if _, err := os.Stat(res.Report.Nodes["sales"].Parquet["out"]); err != nil {
		t.Fatalf("upstream parquet missing: %v", err)
	}

	rows, err := conn.Query(ctx, "SELECT sku, sales_qty, sales_amount FROM etl_m4.sku_sales WHERE run_id = ? ORDER BY sku", res.Report.RunID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var skus []string
	var amount000123 decimal.Decimal
	count := 0
	for rows.Next() {
		var sku string
		var qty int64
		var amt decimal.Decimal
		if err := rows.Scan(&sku, &qty, &amt); err != nil {
			t.Fatal(err)
		}
		if len(sku) < 3 || sku[:3] != "000" {
			t.Fatalf("leading zero lost: %q", sku)
		}
		skus = append(skus, sku)
		if sku == "000123" {
			amount000123 = amt
		}
		count++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if count != 5 {
		t.Fatalf("ch rows=%d skus=%v", count, skus)
	}
	// 000123 appears twice in filtered data with unit_price 19.9900; aggregate is sum(unit_price)=39.9800 (not a true amount*qty, but exact DECIMAL)
	if !amount000123.Equal(decimal.RequireFromString("39.9800")) {
		t.Fatalf("000123 sales_amount=%s, want 39.9800 (sum of DECIMAL unit_price, no float rounding)", amount000123.String())
	}
}

func TestClickHouseRejectsOverflowAndKeepsUpstream(t *testing.T) {
	addr, ok := clickhouseAvailable(t)
	if !ok {
		t.Skip("ClickHouse 不可用，未用 Mock 冒充集成成功。")
	}
	ctx := context.Background()
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{addr},
		Auth: clickhouse.Auth{Database: "default", Username: envOr("ETL_CLICKHOUSE_USER", "default"), Password: os.Getenv("CH_PASSWORD")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS etl_m4")
	_ = conn.Exec(ctx, "DROP TABLE IF EXISTS etl_m4.tiny_amount")
	if err := conn.Exec(ctx, `CREATE TABLE etl_m4.tiny_amount (sku String, amount Decimal(4, 2)) ENGINE = MergeTree ORDER BY sku`); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	csv := "sku,amount\n000111,12.30\n000222,12.31\n000333,100.00\n"
	if err := os.WriteFile(filepath.Join(dir, "data", "amounts.csv"), []byte(csv), 0o644); err != nil {
		t.Fatal(err)
	}
	raw := `{
	  "version":1,"workflow_id":"ch_overflow","execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"src","type":"source.csv","version":1,"config":{"path":"data/amounts.csv","header":true,"columns":[{"name":"sku","type":"VARCHAR"},{"name":"amount","type":"DECIMAL(18,4)"}]}},
	    {"id":"out","type":"sink.clickhouse","version":1,"config":{"connection":"warehouse","database":"etl_m4","table":"tiny_amount","batch_rows":1,"columns":[{"source":"sku","target":"sku"},{"source":"amount","target":"amount"}]}}
	  ],
	  "edges":[{"source":"src","source_port":"out","target":"out","target_port":"in"}]
	}`
	if err := os.WriteFile(filepath.Join(dir, "wf.json"), []byte(raw), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	host, port := "127.0.0.1", 9000
	if i := lastColon(addr); i > 0 {
		host = addr[:i]
		fmt.Sscanf(addr[i+1:], "%d", &port)
	}
	reg, _ := builtin.NewRegistry()
	conns := map[string]connection.Resolved{"warehouse": {ID: "warehouse", Config: connection.Config{Type: "clickhouse", Host: host, Port: port, Database: "etl_m4", Username: envOr("ETL_CLICKHOUSE_USER", "default")}, Password: os.Getenv("CH_PASSWORD")}}
	res, err := executor.Run(ctx, doc, executor.Options{Registry: reg, Workspace: t.TempDir(), Connections: conns})
	if err == nil {
		t.Fatal("expected overflow to fail the sink")
	}
	if res == nil || res.Report == nil {
		t.Fatalf("missing report: %v", err)
	}
	if res.Report.Nodes["src"].Status != execution.StatusSucceeded {
		t.Fatalf("upstream should succeed: %s", res.Report.Nodes["src"].Status)
	}
	if _, err := os.Stat(res.Report.Nodes["src"].Parquet["out"]); err != nil {
		t.Fatalf("upstream artifact missing after sink failure: %v", err)
	}
	if res.Report.Nodes["out"].Status != execution.StatusFailed {
		t.Fatalf("sink=%s", res.Report.Nodes["out"].Status)
	}
	// first row flushed with batch_rows=1 should remain; overflowing row must not be retried blindly
	var n uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM etl_m4.tiny_amount").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("expected 2 confirmed rows left in table, got %d", n)
	}
	var bad uint64
	if err := conn.QueryRow(ctx, "SELECT count() FROM etl_m4.tiny_amount WHERE sku = '000333'").Scan(&bad); err != nil {
		t.Fatal(err)
	}
	if bad != 0 {
		t.Fatalf("overflow row should not have been written, got %d", bad)
	}
}

func lastColon(addr string) int {
	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			return i
		}
	}
	return -1
}
