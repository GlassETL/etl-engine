package workflow_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func registry(t *testing.T) *workflow.Options {
	t.Helper()
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	return &workflow.Options{Registry: reg}
}

func mustValidate(t *testing.T, raw string) *workflow.Result {
	t.Helper()
	opts := registry(t)
	dir := t.TempDir()
	opts.WorkflowDir = dir
	doc, err := workflow.Load(strings.NewReader(raw))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	res, err := workflow.ValidateDocument(doc, *opts)
	if err != nil {
		t.Fatalf("validate: %v", err)
	}
	return res
}

func mustFail(t *testing.T, raw string, code string) workflow.ErrorList {
	t.Helper()
	opts := registry(t)
	opts.WorkflowDir = t.TempDir()
	doc, err := workflow.Load(strings.NewReader(raw))
	if err != nil {
		if code == "WORKFLOW_JSON" {
			if e, ok := err.(workflow.Error); ok && e.Code == code {
				return workflow.ErrorList{e}
			}
		}
		t.Fatalf("load: %v", err)
	}
	_, err = workflow.ValidateDocument(doc, *opts)
	if err == nil {
		t.Fatalf("expected failure with %s", code)
	}
	list, ok := err.(workflow.ErrorList)
	if !ok {
		t.Fatalf("expected ErrorList, got %T: %v", err, err)
	}
	found := false
	for _, e := range list {
		if e.Code == code {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected code %s in %v", code, list)
	}
	return list
}

func sample(mods ...func(map[string]any)) string {
	m := map[string]any{
		"version":     1,
		"workflow_id": "sku_sales",
		"name":        "SKU销量汇总",
		"execution":   map[string]any{"mode": "debug", "materialization": "auto"},
		"retention": map[string]any{
			"success":  map[string]any{"keep_runs": 3, "keep_results": "all_completed"},
			"failure":  map[string]any{"keep_runs": 5, "keep_results": "all_completed"},
			"canceled": map[string]any{"keep_runs": 1, "keep_results": "all_completed"},
		},
		"nodes": []any{
			map[string]any{"id": "orders", "type": "source.csv", "version": 1, "config": map[string]any{"path": "data/orders.csv", "header": true}},
			map[string]any{"id": "valid", "type": "transform.filter", "version": 1, "config": map[string]any{"condition": map[string]any{"field": "quantity", "operator": "gt", "value": 0}}},
			map[string]any{"id": "sales", "type": "transform.aggregate", "version": 1, "config": map[string]any{"group_by": []any{"sku"}, "aggregations": []any{map[string]any{"field": "quantity", "function": "sum", "alias": "sales"}}}},
			map[string]any{"id": "output", "type": "sink.parquet", "version": 1, "config": map[string]any{"path": "output/sales.parquet", "compression": "zstd"}},
		},
		"edges": []any{
			map[string]any{"source": "orders", "source_port": "out", "target": "valid", "target_port": "in"},
			map[string]any{"source": "valid", "source_port": "out", "target": "sales", "target_port": "in"},
			map[string]any{"source": "sales", "source_port": "out", "target": "output", "target_port": "in"},
		},
	}
	for _, mod := range mods {
		mod(m)
	}
	b, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func TestValidWorkflowDefaultsAndExampleFile(t *testing.T) {
	res := mustValidate(t, sample(func(m map[string]any) {
		delete(m, "execution")
		delete(m, "retention")
	}))
	if res.Workflow.Execution.Mode != "debug" {
		t.Fatalf("mode=%s", res.Workflow.Execution.Mode)
	}
	if *res.Workflow.Retention.Success.KeepRuns != 3 || *res.Workflow.Retention.Failure.KeepRuns != 5 || *res.Workflow.Retention.Canceled.KeepRuns != 1 {
		t.Fatalf("unexpected defaults: %+v", res.Workflow.Retention)
	}

	path := filepath.Join("..", "..", "examples", "sku_sales.json")
	doc, err := workflow.LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	opts := registry(t)
	opts.WorkflowDir = doc.SourceDir
	if _, err := workflow.ValidateDocument(doc, *opts); err != nil {
		t.Fatal(err)
	}
}

func TestRejectCyclesDuplicatePortsAndIsolation(t *testing.T) {
	mustFail(t, sample(func(m map[string]any) {
		m["edges"] = append(m["edges"].([]any), map[string]any{"source": "output", "source_port": "out", "target": "orders", "target_port": "in"})
	}), "UNKNOWN_PORT") // sink has no out, source has no in — also a structural problem
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"] = []any{
			map[string]any{"id": "a", "type": "transform.filter", "version": 1, "config": map[string]any{"condition": map[string]any{"field": "x", "operator": "eq", "value": 1}}},
			map[string]any{"id": "b", "type": "transform.filter", "version": 1, "config": map[string]any{"condition": map[string]any{"field": "x", "operator": "eq", "value": 2}}},
		}
		m["edges"] = []any{
			map[string]any{"source": "a", "source_port": "out", "target": "b", "target_port": "in"},
			map[string]any{"source": "b", "source_port": "out", "target": "a", "target_port": "in"},
		}
	}), "CYCLE_DETECTED")
	mustFail(t, sample(func(m map[string]any) {
		nodes := m["nodes"].([]any)
		nodes = append(nodes, map[string]any{"id": "orders", "type": "source.csv", "version": 1, "config": map[string]any{"path": "x.csv"}})
		m["nodes"] = nodes
	}), "DUPLICATE_NODE_ID")
	mustFail(t, sample(func(m map[string]any) {
		m["edges"] = []any{
			map[string]any{"source": "orders", "source_port": "bad", "target": "valid", "target_port": "in"},
			map[string]any{"source": "valid", "source_port": "out", "target": "sales", "target_port": "in"},
			map[string]any{"source": "sales", "source_port": "out", "target": "output", "target_port": "in"},
		}
	}), "UNKNOWN_PORT")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"] = append(m["nodes"].([]any), map[string]any{"id": "orphan", "type": "sink.console", "version": 1, "config": map[string]any{}})
	}), "ISOLATED_NODE")
	mustFail(t, sample(func(m map[string]any) {
		m["edges"] = append(m["edges"].([]any), map[string]any{"source": "sales", "source_port": "out", "target": "output", "target_port": "in"})
	}), "DUPLICATE_EDGE")
	mustFail(t, sample(func(m map[string]any) {
		m["edges"] = append(m["edges"].([]any), map[string]any{"source": "valid", "source_port": "out", "target": "valid", "target_port": "in"})
	}), "SELF_EDGE")
	mustFail(t, sample(func(m map[string]any) {
		// remove filter incoming
		m["edges"] = []any{
			map[string]any{"source": "sales", "source_port": "out", "target": "output", "target_port": "in"},
		}
	}), "MISSING_REQUIRED_PORT")
}

func TestRejectJoinArityAndUnknownType(t *testing.T) {
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"] = []any{
			map[string]any{"id": "left", "type": "source.csv", "version": 1, "config": map[string]any{"path": "a.csv"}},
			map[string]any{"id": "right", "type": "source.csv", "version": 1, "config": map[string]any{"path": "b.csv"}},
			map[string]any{"id": "join1", "type": "transform.join", "version": 1, "config": map[string]any{"join_type": "inner", "keys": []any{map[string]any{"left": "id", "right": "id"}}}},
			map[string]any{"id": "out", "type": "sink.console", "version": 1, "config": map[string]any{}},
		}
		m["edges"] = []any{
			map[string]any{"source": "left", "source_port": "out", "target": "join1", "target_port": "left"},
			map[string]any{"source": "right", "source_port": "out", "target": "join1", "target_port": "left"},
			map[string]any{"source": "join1", "source_port": "out", "target": "out", "target_port": "in"},
		}
	}), "PORT_ARITY")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"] = []any{
			map[string]any{"id": "left", "type": "source.csv", "version": 1, "config": map[string]any{"path": "a.csv"}},
			map[string]any{"id": "right", "type": "source.csv", "version": 1, "config": map[string]any{"path": "b.csv"}},
			map[string]any{"id": "join1", "type": "transform.join", "version": 1, "config": map[string]any{"join_type": "inner", "keys": []any{map[string]any{"left": "id", "right": "id"}}}},
			map[string]any{"id": "out", "type": "sink.console", "version": 1, "config": map[string]any{}},
		}
		m["edges"] = []any{
			map[string]any{"source": "left", "source_port": "out", "target": "join1", "target_port": "left"},
			map[string]any{"source": "join1", "source_port": "out", "target": "out", "target_port": "in"},
		}
	}), "MISSING_REQUIRED_PORT")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"].([]any)[0].(map[string]any)["type"] = "source.does_not_exist"
	}), "UNKNOWN_NODE_TYPE")
}

func TestRejectExecutionRetentionAndParameters(t *testing.T) {
	mustFail(t, sample(func(m map[string]any) {
		m["execution"] = map[string]any{"mode": "turbo"}
	}), "INVALID_EXECUTION_MODE")
	mustFail(t, sample(func(m map[string]any) {
		m["execution"] = map[string]any{"materialization": "everywhere"}
	}), "INVALID_MATERIALIZATION")
	mustFail(t, sample(func(m map[string]any) {
		m["retention"] = map[string]any{"success": map[string]any{"keep_runs": -1}}
	}), "INVALID_RETENTION")
	mustFail(t, sample(func(m map[string]any) {
		m["retention"] = map[string]any{"failure": map[string]any{"keep_results": "maybe"}}
	}), "INVALID_RETENTION")
	mustFail(t, sample(func(m map[string]any) {
		m["workflow_id"] = "1bad"
	}), "INVALID_WORKFLOW_ID")
	mustFail(t, sample(func(m map[string]any) {
		delete(m, "workflow_id")
	}), "INVALID_WORKFLOW_ID")
	mustFail(t, sample(func(m map[string]any) {
		m["version"] = 2
	}), "INVALID_VERSION")
	mustFail(t, sample(func(m map[string]any) {
		m["resources"] = map[string]any{"memory_limit": "lots"}
	}), "INVALID_RESOURCE")
	mustFail(t, sample(func(m map[string]any) {
		m["parameters"] = map[string]any{"cutoff": map[string]any{"type": "sql"}}
	}), "INVALID_PARAMETER")
	mustFail(t, sample(func(m map[string]any) {
		m["parameters"] = map[string]any{"cutoff": map[string]any{"type": "integer", "value": "abc"}}
	}), "INVALID_PARAMETER")
}

func TestKeepRunsZeroAndLargeIntegerParameter(t *testing.T) {
	raw := sample(func(m map[string]any) {
		m["retention"] = map[string]any{"success": map[string]any{"keep_runs": 0, "keep_results": "none"}}
		m["parameters"] = map[string]any{
			"big":  map[string]any{"type": "integer", "value": json.Number("9007199254740993")},
			"amt":  map[string]any{"type": "decimal", "value": "0.10"},
			"when": map[string]any{"type": "date", "default": "2026-01-01"},
		}
	})
	// json.Marshal of json.Number works, but sample uses json.Marshal which may turn Number into string if we set it as Number.
	// Rebuild with raw injection to keep the integer unquoted.
	raw = strings.Replace(raw, `"workflow_id":"sku_sales"`, `"workflow_id":"sku_sales","parameters":{"big":{"type":"integer","value":9007199254740993},"amt":{"type":"decimal","value":"0.10"}}`, 1)
	res := mustValidate(t, raw)
	if *res.Workflow.Retention.Success.KeepRuns != 0 {
		t.Fatalf("keep_runs=%v", *res.Workflow.Retention.Success.KeepRuns)
	}
	big := res.Workflow.Parameters["big"]
	n, ok := big.Value.(json.Number)
	if !ok {
		t.Fatalf("big value type %T", big.Value)
	}
	if n.String() != "9007199254740993" {
		t.Fatalf("precision lost: %s", n)
	}
}

func TestRejectPathTraversalAndInvalidConfig(t *testing.T) {
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"].([]any)[0].(map[string]any)["config"] = map[string]any{"path": "../../etc/passwd"}
	}), "PATH_NOT_ALLOWED")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"].([]any)[1].(map[string]any)["config"] = map[string]any{"condition": map[string]any{"field": "quantity", "operator": "matches_regex", "value": ".*"}}
	}), "INVALID_NODE_CONFIG")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"].([]any)[2].(map[string]any)["config"] = map[string]any{"group_by": []any{"sku"}}
	}), "INVALID_NODE_CONFIG")
}

func TestFilterLogicTreeAndJoinHappyPath(t *testing.T) {
	raw := sample(func(m map[string]any) {
		m["workflow_id"] = "sku_join"
		m["nodes"] = []any{
			map[string]any{"id": "orders", "type": "source.csv", "version": 1, "config": map[string]any{"path": "orders.csv"}},
			map[string]any{"id": "costs", "type": "source.csv", "version": 1, "config": map[string]any{"path": "costs.csv"}},
			map[string]any{"id": "valid", "type": "transform.filter", "version": 1, "config": map[string]any{"condition": map[string]any{"and": []any{
				map[string]any{"field": "quantity", "operator": "gt", "value": 0},
				map[string]any{"not": map[string]any{"field": "sku", "operator": "is_null"}},
			}}}},
			map[string]any{"id": "joined", "type": "transform.join", "version": 1, "config": map[string]any{"join_type": "left", "keys": []any{map[string]any{"left": "sku", "right": "sku"}}}},
			map[string]any{"id": "out", "type": "sink.console", "version": 1, "config": map[string]any{"limit": 100}},
		}
		m["edges"] = []any{
			map[string]any{"source": "orders", "source_port": "out", "target": "valid", "target_port": "in"},
			map[string]any{"source": "valid", "source_port": "out", "target": "joined", "target_port": "left"},
			map[string]any{"source": "costs", "source_port": "out", "target": "joined", "target_port": "right"},
			map[string]any{"source": "joined", "source_port": "out", "target": "out", "target_port": "in"},
		}
	})
	mustValidate(t, raw)
}

func TestLoadRejectsInvalidJSON(t *testing.T) {
	_, err := workflow.Load(bytes.NewReader([]byte("{")))
	if err == nil {
		t.Fatal("expected json error")
	}
}

func TestUnknownEdgeNodeAndDisconnectedGraph(t *testing.T) {
	mustFail(t, sample(func(m map[string]any) {
		m["edges"].([]any)[0].(map[string]any)["source"] = "missing"
	}), "UNKNOWN_EDGE_NODE")
	mustFail(t, sample(func(m map[string]any) {
		m["nodes"] = append(m["nodes"].([]any),
			map[string]any{"id": "other", "type": "source.csv", "version": 1, "config": map[string]any{"path": "b.csv"}},
			map[string]any{"id": "other_out", "type": "sink.console", "version": 1, "config": map[string]any{}},
		)
		m["edges"] = append(m["edges"].([]any), map[string]any{"source": "other", "source_port": "out", "target": "other_out", "target_port": "in"})
	}), "DISCONNECTED_GRAPH")
}

func TestSingleNodeWorkflowAllowed(t *testing.T) {
	raw := sample(func(m map[string]any) {
		m["nodes"] = []any{map[string]any{"id": "orders", "type": "source.csv", "version": 1, "config": map[string]any{"path": "data/orders.csv"}}}
		m["edges"] = []any{}
	})
	mustValidate(t, raw)
}

func TestPathAllowedDirOverride(t *testing.T) {
	opts := registry(t)
	opts.WorkflowDir = t.TempDir()
	outside := t.TempDir()
	target := filepath.Join(outside, "orders.csv")
	if err := os.WriteFile(target, []byte("sku\n0001\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	raw := sample(func(m map[string]any) {
		m["nodes"].([]any)[0].(map[string]any)["config"] = map[string]any{"path": target}
	})
	doc, err := workflow.Load(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := workflow.ValidateDocument(doc, *opts); err == nil {
		t.Fatal("expected path rejection without allowed-dir")
	}
	opts.AllowedDirs = []string{outside}
	if _, err := workflow.ValidateDocument(doc, *opts); err != nil {
		t.Fatal(err)
	}
}
