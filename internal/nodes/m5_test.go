package nodes_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/xuri/excelize/v2"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/nodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func TestM5JSONRenameLimitAndCSV(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_json.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir()})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.Report.Status != execution.StatusSucceeded {
		t.Fatalf("status=%s err=%v", res.Report.Status, res.Report.Error)
	}
	if got := *res.Report.Nodes["orders"].RowCount; got != 3 {
		t.Fatalf("json rows=%d", got)
	}
	if got := *res.Report.Nodes["renamed"].RowCount; got != 3 {
		t.Fatalf("rename rows=%d", got)
	}
}

func TestM5ExcelAndAllocationWorkflow(t *testing.T) {
	dir := t.TempDir()
	xlsx := filepath.Join(dir, "data", "orders.xlsx")
	if err := os.MkdirAll(filepath.Dir(xlsx), 0o755); err != nil {
		t.Fatal(err)
	}
	f := excelize.NewFile()
	_ = f.SetSheetName("Sheet1", "orders")
	rows := [][]any{
		{"order_id", "sku", "quantity", "unit_price"},
		{1, "000123", 2, "19.9900"},
		{2, "000456", 1, "10.0000"},
	}
	for i, r := range rows {
		for j, v := range r {
			cell, _ := excelize.CoordinatesToCellName(j+1, i+1)
			_ = f.SetCellValue("orders", cell, v)
		}
	}
	if err := f.SaveAs(xlsx); err != nil {
		t.Fatal(err)
	}
	wf := `{
	  "version":1,"workflow_id":"excel_src","execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"src","type":"source.excel","version":1,"config":{"path":"data/orders.xlsx","sheet":"orders","header":true,
	      "columns":[{"name":"order_id","type":"INTEGER"},{"name":"sku","type":"VARCHAR"},{"name":"quantity","type":"INTEGER"},{"name":"unit_price","type":"DECIMAL(18,4)"}]}},
	    {"id":"out","type":"sink.csv","version":1,"config":{"path":"output/from_excel.csv","header":true}}
	  ],
	  "edges":[{"source":"src","source_port":"out","target":"out","target_port":"in"}]
	}`
	if err := os.WriteFile(filepath.Join(dir, "wf.json"), []byte(wf), 0o644); err != nil {
		t.Fatal(err)
	}
	reg, _ := builtin.NewRegistry()
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir()})
	if err != nil {
		t.Fatalf("excel run: %v", err)
	}
	if res.Report.Status != execution.StatusSucceeded || *res.Report.Nodes["src"].RowCount != 2 {
		t.Fatalf("report %+v", res.Report.Nodes["src"])
	}
	// leading zero kept in csv
	b, err := os.ReadFile(filepath.Join(dir, "output", "from_excel.csv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "000123") {
		t.Fatalf("SKU leading zero lost: %s", b)
	}

	// allocation example
	adoc, err := workflow.LoadFile(filepath.Join("..", "..", "examples", "sku_allocation.json"))
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	ares, err := executor.Run(context.Background(), adoc, executor.Options{Registry: reg, Workspace: ws})
	if err != nil {
		t.Fatalf("alloc run: %v", err)
	}
	if ares.Report.Status != execution.StatusSucceeded {
		t.Fatalf("alloc status=%s err=%v", ares.Report.Status, ares.Report.Error)
	}
	// 4 fees: F100 -> 3 rows, F101 -> 3, F200 -> 2, F102 -> 3 = 11
	if got := *ares.Report.Nodes["alloc"].RowCount; got != 11+4+0 && got != 15 {
		// materialize sums all ports: out+summary+rejected. out=11, summary=4, rejected=0 => 15
		t.Logf("alloc port total rows=%d", got)
	}
	if *ares.Report.Nodes["alloc"].RowCount != 15 {
		t.Fatalf("expected 11 out + 4 summary + 0 rejected = 15, got %d", *ares.Report.Nodes["alloc"].RowCount)
	}
}

func TestM5UnionDistinctSQL(t *testing.T) {
	dir := t.TempDir()
	_ = os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	_ = os.WriteFile(filepath.Join(dir, "data", "a.csv"), []byte("sku,qty\n000111,1\n000111,1\n000222,2\n"), 0o644)
	_ = os.WriteFile(filepath.Join(dir, "data", "b.csv"), []byte("sku,qty\n000333,3\n"), 0o644)
	raw := `{
	  "version":1,"workflow_id":"union_sql","execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"a","type":"source.csv","version":1,"config":{"path":"data/a.csv","header":true,"columns":[{"name":"sku","type":"VARCHAR"},{"name":"qty","type":"INTEGER"}]}},
	    {"id":"b","type":"source.csv","version":1,"config":{"path":"data/b.csv","header":true,"columns":[{"name":"sku","type":"VARCHAR"},{"name":"qty","type":"INTEGER"}]}},
	    {"id":"u","type":"transform.union","version":1,"config":{"by_name":true,"all":true}},
	    {"id":"d","type":"transform.distinct","version":1,"config":{}},
	    {"id":"s","type":"transform.sql","version":1,"config":{"sql":"SELECT sku, qty FROM input WHERE qty >= 2"}}
	  ],
	  "edges":[
	    {"source":"a","source_port":"out","target":"u","target_port":"in"},
	    {"source":"b","source_port":"out","target":"u","target_port":"in"},
	    {"source":"u","source_port":"out","target":"d","target_port":"in"},
	    {"source":"d","source_port":"out","target":"s","target_port":"in"}
	  ]
	}`
	_ = os.WriteFile(filepath.Join(dir, "wf.json"), []byte(raw), 0o644)
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	reg, _ := builtin.NewRegistry()
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir(), AllowSQL: true})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if *res.Report.Nodes["u"].RowCount != 4 {
		t.Fatalf("union all rows=%d", *res.Report.Nodes["u"].RowCount)
	}
	if *res.Report.Nodes["d"].RowCount != 3 {
		t.Fatalf("distinct rows=%d (want 3 unique)", *res.Report.Nodes["d"].RowCount)
	}
	if *res.Report.Nodes["s"].RowCount != 2 {
		t.Fatalf("sql rows=%d want 2 (000222,000333)", *res.Report.Nodes["s"].RowCount)
	}
}

func TestSQLRejectsWrites(t *testing.T) {
	if _, err := nodes.ValidateSelectSQLForTest("INSERT INTO t VALUES (1)"); err == nil {
		t.Fatal("expected reject")
	}
	if _, err := nodes.ValidateSelectSQLForTest("SELECT 1; DROP TABLE x"); err == nil {
		t.Fatal("expected reject multi")
	}
}

func TestFeishuBitableAgainstTestServer(t *testing.T) {
	var tokenHits, listHits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/open-apis/auth/v3/tenant_access_token/internal"):
			tokenHits++
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "tok", "expire": 3600})
		case strings.Contains(r.URL.Path, "/open-apis/bitable/v1/apps/bas1/tables/tbl1/records"):
			listHits++
			if r.Header.Get("Authorization") != "Bearer tok" {
				http.Error(w, "unauthorized", 401)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 0,
				"data": map[string]any{
					"has_more": false,
					"items": []map[string]any{
						{"record_id": "rec1", "fields": map[string]any{"sku": "000123", "amount": "19.9900"}},
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	raw := `{
	  "version":1,"workflow_id":"feishu_bt","execution":{"mode":"debug"},
	  "edges":[],
	  "nodes":[
	    {"id":"src","type":"source.feishu_bitable","version":1,"config":{
	      "connection":"feishu_main","app_token":"bas1","table_id":"tbl1",
	      "columns":[{"name":"record_id","type":"VARCHAR"},{"name":"sku","type":"VARCHAR"},{"name":"amount","type":"DECIMAL(18,4)"}]
	    }}
	  ]
	}`
	_ = os.WriteFile(filepath.Join(dir, "wf.json"), []byte(raw), 0o644)
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FEISHU_APP_SECRET", "secret-from-env")
	conns := map[string]connection.Resolved{
		"feishu_main": {
			ID:        "feishu_main",
			Config:    connection.Config{Type: "feishu", Host: srv.URL, AppID: "cli_test", AppSecretEnv: "FEISHU_APP_SECRET", BaseURL: srv.URL},
			AppSecret: os.Getenv("FEISHU_APP_SECRET"),
		},
	}
	// Host as base: BaseURL field used
	reg, _ := builtin.NewRegistry()
	res, err := executor.Run(context.Background(), doc, executor.Options{Registry: reg, Workspace: t.TempDir(), Connections: conns})
	if err != nil {
		t.Fatalf("feishu: %v", err)
	}
	if res.Report.Status != execution.StatusSucceeded || *res.Report.Nodes["src"].RowCount != 1 {
		t.Fatalf("status=%s nodes=%+v", res.Report.Status, res.Report.Nodes["src"])
	}
	if tokenHits == 0 || listHits == 0 {
		t.Fatalf("server not hit token=%d list=%d", tokenHits, listHits)
	}
	_ = decimal.Zero
}

func TestMySQLAndMongoLiveWhenAvailable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}

	mysqlPass := os.Getenv("MYSQL_PASSWORD")
	if mysqlPass == "" {
		mysqlPass = "studio-dev-only"
	}
	mysql := connection.Resolved{ID: "mysql_main", Config: connection.Config{Type: "mysql", Host: "127.0.0.1", Port: 13306, Database: "etl_studio_test", Username: "studio"}, Password: mysqlPass}
	if err := nodes.PingMySQL(ctx, mysql); err != nil {
		t.Logf("MySQL 13306 不可用，跳过真实读取：%v", err)
	} else {
		dir := t.TempDir()
		wf := `{
		  "version":1,"workflow_id":"mysql_live","execution":{"mode":"debug"},
		  "nodes":[
		    {"id":"orders","type":"source.mysql","version":1,"config":{"connection":"mysql_main","table":"selftest_orders"}},
		    {"id":"out","type":"sink.csv","version":1,"config":{"path":"output/mysql.csv","header":true}}
		  ],
		  "edges":[{"source":"orders","source_port":"out","target":"out","target_port":"in"}]
		}`
		if err := os.WriteFile(filepath.Join(dir, "wf.json"), []byte(wf), 0o644); err != nil {
			t.Fatal(err)
		}
		doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
		if err != nil {
			t.Fatal(err)
		}
		res, err := executor.Run(ctx, doc, executor.Options{Registry: reg, Workspace: t.TempDir(), Connections: map[string]connection.Resolved{"mysql_main": mysql}})
		if err != nil {
			t.Fatalf("mysql live: %v", err)
		}
		if res.Report.Nodes["orders"].RowCount == nil || *res.Report.Nodes["orders"].RowCount == 0 {
			t.Fatalf("mysql live returned no rows: %+v", res.Report.Nodes)
		}
	}

	mongo := connection.Resolved{ID: "mongo_main", Config: connection.Config{Type: "mongodb", Host: "127.0.0.1", Port: 27017, Database: "etl"}}
	if err := nodes.PingMongo(ctx, mongo); err != nil {
		t.Logf("MongoDB 27017 不可用，跳过真实读取：%v", err)
		return
	}
	dir := t.TempDir()
	wf := `{
	  "version":1,"workflow_id":"mongo_live","execution":{"mode":"debug"},
	  "nodes":[
	    {"id":"orders","type":"source.mongodb","version":1,"config":{"connection":"mongo_main","collection":"orders"}},
	    {"id":"out","type":"sink.csv","version":1,"config":{"path":"output/mongo.csv","header":true}}
	  ],
	  "edges":[{"source":"orders","source_port":"out","target":"out","target_port":"in"}]
	}`
	if err := os.WriteFile(filepath.Join(dir, "wf.json"), []byte(wf), 0o644); err != nil {
		t.Fatal(err)
	}
	doc, err := workflow.LoadFile(filepath.Join(dir, "wf.json"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := executor.Run(ctx, doc, executor.Options{Registry: reg, Workspace: t.TempDir(), Connections: map[string]connection.Resolved{"mongo_main": mongo}})
	if err != nil {
		t.Fatalf("mongo live: %v", err)
	}
	if res.Report.Nodes["orders"].RowCount == nil || *res.Report.Nodes["orders"].RowCount == 0 {
		t.Fatalf("mongo live returned no rows: %+v", res.Report.Nodes)
	}
}
