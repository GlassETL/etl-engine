package preview

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/nodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

// Result is a controlled preview page. DECIMAL and large integers are strings. Unknown counts are omitted (not 0).
type Result struct {
	NodeID        string           `json:"node_id"`
	Port          string           `json:"port"`
	RunID         string           `json:"run_id,omitempty"`
	Source        string           `json:"source"`
	ArtifactState string           `json:"artifact_state,omitempty"`
	Schema        dataset.Schema   `json:"schema"`
	Rows          []map[string]any `json:"rows"`
	RowCount      *int64           `json:"row_count"`
	Truncated     bool             `json:"truncated"`
	Limit         int              `json:"limit"`
}

// FromArtifact reads a committed run snapshot. It never re-queries the live source.
func FromArtifact(ctx context.Context, workspace, workflowID, runID, nodeID, port string, limit int) (*Result, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	uri := artifact.NodeParquet(workspace, workflowID, runID, nodeID, port)
	state := artifact.StateAvailable
	if man, err := artifact.Load(artifact.ManifestPath(workspace, workflowID, runID)); err == nil {
		found := false
		for _, it := range man.Items {
			if it.NodeID == nodeID && it.Port == port {
				found = true
				state = it.State
				if it.URI != "" {
					uri = it.URI
				}
			}
		}
		if !found {
			state = artifact.StateMissing
		}
	}
	switch state {
	case artifact.StateExpired, artifact.StateNotRetained, artifact.StateDeleting:
		return nil, fmt.Errorf("该运行的计算结果已过期或未保留（状态：%s），不会重新查询实时数据源来冒充历史预览", state)
	case artifact.StateMissing, artifact.StateArchiveFailed:
		return nil, fmt.Errorf("该运行的计算结果不可用（状态：%s），不会重新查询实时数据源", state)
	}
	if _, err := os.Stat(uri); err != nil {
		return nil, fmt.Errorf("历史产物文件不存在或无法读取，不会重新查询实时数据源：%w", err)
	}
	rows, schema, total, truncated, err := readParquetPage(ctx, uri, limit)
	if err != nil {
		return nil, err
	}
	return &Result{
		NodeID: nodeID, Port: port, RunID: runID, Source: "run_artifact",
		ArtifactState: state, Schema: schema, Rows: rows, RowCount: total, Truncated: truncated, Limit: limit,
	}, nil
}

// FromWorkflow runs only the target node and its ancestors, never executing sink side effects.
func FromWorkflow(ctx context.Context, doc *workflow.Document, reg *node.Registry, workspace, nodeID, port string, limit int, allowed []string) (*Result, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	sub, previewNode, previewPort, err := subgraphForPreview(doc, reg, nodeID, port)
	if err != nil {
		return nil, err
	}
	res, err := executor.Run(ctx, sub, executor.Options{
		Registry:    reg,
		Workspace:   workspace,
		WorkflowDir: doc.SourceDir,
		AllowedDirs: allowed,
	})
	if err != nil {
		return nil, err
	}
	st, ok := res.Report.Nodes[previewNode]
	if !ok || st.Status != execution.StatusSucceeded {
		status := ""
		if ok {
			status = st.Status
		}
		return nil, fmt.Errorf("预览所需节点 %s 未成功执行（状态 %s）", previewNode, status)
	}
	uri := ""
	if st.Parquet != nil {
		uri = st.Parquet[previewPort]
	}
	if uri == "" {
		return nil, fmt.Errorf("节点 %s 端口 %s 没有可用预览产物", previewNode, previewPort)
	}
	rows, schema, total, truncated, err := readParquetPage(ctx, uri, limit)
	if err != nil {
		return nil, err
	}
	return &Result{
		NodeID: nodeID, Port: port, RunID: res.Report.RunID, Source: "edit_preview",
		ArtifactState: artifact.StateAvailable, Schema: schema, Rows: rows, RowCount: total, Truncated: truncated, Limit: limit,
	}, nil
}

func subgraphForPreview(doc *workflow.Document, reg *node.Registry, nodeID, port string) (*workflow.Document, string, string, error) {
	if doc == nil || doc.Workflow == nil {
		return nil, "", "", fmt.Errorf("工作流为空")
	}
	wf := *doc.Workflow
	target, ok := findNode(&wf, nodeID)
	if !ok {
		return nil, "", "", fmt.Errorf("工作流中没有节点 %s", nodeID)
	}
	previewNode, previewPort := nodeID, port
	if port == "" {
		previewPort = "out"
	}
	def, err := reg.Lookup(target.Type, target.Version)
	if err == nil && def.Category == node.CategorySink {
		var incoming []workflow.Edge
		for _, e := range wf.Edges {
			if e.Target == nodeID {
				incoming = append(incoming, e)
			}
		}
		if len(incoming) == 0 {
			return nil, "", "", fmt.Errorf("输出节点 %s 没有输入，无法预览且不会执行写入", nodeID)
		}
		chosen := incoming[0]
		if port != "" && port != "in" && port != "out" {
			for _, e := range incoming {
				if e.TargetPort == port || e.SourcePort == port {
					chosen = e
					break
				}
			}
		}
		previewNode, previewPort = chosen.Source, chosen.SourcePort
	}
	keep := map[string]bool{previewNode: true}
	changed := true
	for changed {
		changed = false
		for _, e := range wf.Edges {
			if keep[e.Target] && !keep[e.Source] {
				keep[e.Source] = true
				changed = true
			}
		}
	}
	var ns []workflow.Node
	for _, n := range wf.Nodes {
		if !keep[n.ID] {
			continue
		}
		d, err := reg.Lookup(n.Type, n.Version)
		if err == nil && d.Category == node.CategorySink {
			continue
		}
		ns = append(ns, n)
	}
	idset := map[string]bool{}
	for _, n := range ns {
		idset[n.ID] = true
	}
	var edges []workflow.Edge
	for _, e := range wf.Edges {
		if idset[e.Source] && idset[e.Target] {
			edges = append(edges, e)
		}
	}
	if ns == nil {
		ns = []workflow.Node{}
	}
	if edges == nil {
		edges = []workflow.Edge{}
	}
	subWF := wf
	subWF.Nodes = ns
	subWF.Edges = edges
	raw, err := json.Marshal(subWF)
	if err != nil {
		return nil, "", "", err
	}
	sub, err := workflow.Load(bytes.NewReader(raw))
	if err != nil {
		return nil, "", "", err
	}
	sub.SourceDir = doc.SourceDir
	sub.SourcePath = doc.SourcePath
	return sub, previewNode, previewPort, nil
}

func findNode(wf *workflow.Workflow, id string) (workflow.Node, bool) {
	for _, n := range wf.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return workflow.Node{}, false
}

func readParquetPage(ctx context.Context, uri string, limit int) ([]map[string]any, dataset.Schema, *int64, bool, error) {
	dir, err := os.MkdirTemp("", "etl-preview-*")
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	defer os.RemoveAll(dir)
	sess, err := eng.Open(ctx, eng.Config{WorkDir: dir, Threads: 2, MemoryLimit: "1GB", MaxTempSize: "2GB"})
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	defer sess.Close()
	quoted, err := eng.QuoteString(uri)
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	if err := sess.CreateTableAs(ctx, "preview", "preview", "SELECT * FROM read_parquet("+quoted+")"); err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	schema, err := sess.DescribeTable(ctx, "preview", "preview")
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	total, err := sess.Count(ctx, "preview", "preview")
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	rowsQ, err := sess.Query(ctx, "preview", "page", fmt.Sprintf("SELECT * FROM %s LIMIT %d", eng.MustIdent("preview"), limit))
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	defer rowsQ.Close()
	cols, err := rowsQ.Columns()
	if err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	var out []map[string]any
	for rowsQ.Next() {
		raw := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range raw {
			ptrs[i] = &raw[i]
		}
		if err := rowsQ.Scan(ptrs...); err != nil {
			return nil, dataset.Schema{}, nil, false, err
		}
		row := map[string]any{}
		for i, c := range cols {
			row[c] = nodes.NormalizePreviewValue(raw[i])
		}
		out = append(out, row)
	}
	if err := rowsQ.Err(); err != nil {
		return nil, dataset.Schema{}, nil, false, err
	}
	truncated := total != nil && int64(len(out)) < *total
	return out, schema, total, truncated, nil
}
