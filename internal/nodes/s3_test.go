package nodes_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/nodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func TestConnectionsRejectPlainS3Keys(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "conn.json")
	if err := os.WriteFile(p, []byte(`{"connections":{"obj":{"type":"s3","host":"127.0.0.1","port":19000,"bucket":"etl","access_key":"AKI","secret_key":"SECRET"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := connection.LoadFile(p); err == nil {
		t.Fatal("expected plaintext access/secret key to be rejected")
	}
}

func rustfsResolved(t *testing.T) (connection.Resolved, bool) {
	t.Helper()
	endpoint := os.Getenv("ETL_S3_ENDPOINT")
	if endpoint == "" {
		endpoint = "127.0.0.1:19000"
	}
	access := os.Getenv("ETL_S3_ACCESS_KEY")
	if access == "" {
		access = "etlselftest"
	}
	secret := os.Getenv("ETL_S3_SECRET_KEY")
	if secret == "" {
		secret = "etlselftest-secret1"
	}
	bucket := os.Getenv("ETL_S3_BUCKET")
	if bucket == "" {
		bucket = "etlselftest"
	}
	host := endpoint
	port := 0
	if i := strings.LastIndex(endpoint, ":"); i > 0 && !strings.Contains(endpoint, "://") {
		host = endpoint[:i]
		fmtPort := endpoint[i+1:]
		for _, ch := range fmtPort {
			if ch >= '0' && ch <= '9' {
				port = port*10 + int(ch-'0')
			}
		}
	}
	cfg := connection.Resolved{
		ID: "object",
		Config: connection.Config{
			Type: "rustfs", Host: host, Port: port, Bucket: bucket,
			AccessKeyEnv: "ETL_S3_ACCESS_KEY", SecretKeyEnv: "ETL_S3_SECRET_KEY",
		},
		AccessKey: access, SecretKey: secret,
	}
	if err := nodes.PingS3(context.Background(), cfg); err != nil {
		t.Logf("RustFS/S3 本地服务不可用，跳过真实对象存储集成：%v", err)
		return cfg, false
	}
	return cfg, true
}

func TestS3ParquetRoundTripOnRustFS(t *testing.T) {
	cfg, ok := rustfsResolved(t)
	if !ok {
		t.Skip("本地 RustFS 未启动，对象存储路径未在本次进程验证")
	}
	ctx := context.Background()
	if err := nodes.EnsureBucket(ctx, cfg, cfg.Config.Bucket); err != nil {
		t.Fatal(err)
	}
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	orders, err := os.ReadFile(filepath.Join("..", "..", "examples", "data", "orders.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "orders.csv"), orders, 0o644); err != nil {
		t.Fatal(err)
	}
	writeWF := `{
	  "version":1,"workflow_id":"s3_roundtrip","name":"对象存储往返",
	  "execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"orders","type":"source.csv","version":1,"config":{"path":"orders.csv","header":true}},
	    {"id":"out","type":"sink.s3","version":1,"config":{"connection":"object","key":"runs/{run_id}/sales.parquet","format":"parquet"}}
	  ],
	  "edges":[{"source":"orders","source_port":"out","target":"out","target_port":"in"}]
	}`
	if err := os.WriteFile(filepath.Join(ws, "write.json"), []byte(writeWF), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(filepath.Join(ws, "write.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(ctx, doc, executor.Options{
		Registry: reg, Workspace: filepath.Join(ws, "ws1"), WorkflowDir: ws,
		Connections: map[string]connection.Resolved{"object": cfg},
	})
	if err != nil {
		t.Fatalf("sink.s3: %v", err)
	}
	if res.Report.Status != "succeeded" {
		t.Fatalf("status=%s err=%v", res.Report.Status, res.Report.Error)
	}
	runID := res.Report.RunID
	key := "runs/" + runID + "/sales.parquet"
	readWF := `{
	  "version":1,"workflow_id":"s3_read","name":"读取对象",
	  "execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"src","type":"source.s3","version":1,"config":{"connection":"object","key":"` + key + `","format":"parquet"}},
	    {"id":"csv","type":"sink.csv","version":1,"config":{"path":"output/from_s3.csv","header":true}}
	  ],
	  "edges":[{"source":"src","source_port":"out","target":"csv","target_port":"in"}]
	}`
	if err := os.WriteFile(filepath.Join(ws, "read.json"), []byte(readWF), 0o644); err != nil {
		t.Fatal(err)
	}
	doc2, err := workflow.LoadFile(filepath.Join(ws, "read.json"))
	if err != nil {
		t.Fatal(err)
	}
	res2, err := executor.Run(ctx, doc2, executor.Options{
		Registry: reg, Workspace: filepath.Join(ws, "ws2"), WorkflowDir: ws,
		Connections: map[string]connection.Resolved{"object": cfg},
	})
	if err != nil {
		t.Fatalf("source.s3: %v", err)
	}
	if res2.Report.Status != "succeeded" {
		t.Fatalf("read status=%s err=%v", res2.Report.Status, res2.Report.Error)
	}
	got := res2.Report.Nodes["src"].RowCount
	want := res.Report.Nodes["orders"].RowCount
	if got == nil || want == nil || *got != *want {
		t.Fatalf("roundtrip rows got=%v want=%v key=%s", got, want, key)
	}
}
