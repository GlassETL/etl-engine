package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/checkpoint"
	"github.com/GlassETL/etl-engine/internal/compiler"
	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/dataset"
	eng "github.com/GlassETL/etl-engine/internal/engine/duckdb"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/resource"
	"github.com/GlassETL/etl-engine/internal/testnodes"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

// Options controls a single run or compile.
type Options struct {
	Registry       *node.Registry
	Workspace      string
	WorkflowDir    string
	AllowedDirs    []string
	RunID          string
	KeepTemp       bool
	SkipParquet    bool
	AllowTestNodes bool
	TargetNode     string
	SkipSinks      bool
	Connections    map[string]connection.Resolved
	AllowSQL       bool
	Resume         *checkpoint.Request
}

// Result is a finished run plus its report and event log path.
type Result struct {
	Report *execution.Report
	Layout *resource.Layout
}

// Compile validates the workflow and builds a plan without executing sinks or opening DuckDB.
func Compile(doc *workflow.Document, opts Options) (*compiler.Plan, *workflow.Result, error) {
	validated, graph, err := validateAndGraph(doc, opts)
	if err != nil {
		return nil, nil, err
	}
	plan, err := compiler.BuildPlan(validated.Workflow, graph, opts.Registry)
	if err != nil {
		return nil, validated, err
	}
	return plan, validated, nil
}

// Run executes a validated workflow in debug mode, one node at a time.
func Run(ctx context.Context, doc *workflow.Document, opts Options) (*Result, error) {
	if opts.Registry == nil {
		return nil, fmt.Errorf("未提供节点注册表")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if opts.WorkflowDir == "" && doc != nil && doc.SourceDir != "" {
		opts.WorkflowDir = doc.SourceDir
	}

	runID := opts.RunID
	if runID == "" {
		runID = resource.NewRunID()
	}

	validated, graph, verr := validateAndGraph(doc, opts)
	started := time.Now().UTC()
	wfID := "unknown"
	if doc != nil && doc.Workflow != nil && doc.Workflow.WorkflowID != "" {
		wfID = doc.Workflow.WorkflowID
	}

	layout, err := resource.PrepareLayout(opts.Workspace, wfID, runID)
	if err != nil {
		return nil, err
	}
	log, err := execution.CreateLog(layout.EventsPath)
	if err != nil {
		return nil, err
	}
	defer log.Close()

	rep := &execution.Report{
		RunID:      runID,
		WorkflowID: wfID,
		Status:     execution.StatusValidating,
		Mode:       workflow.DefaultExecutionMode,
		StartedAt:  started,
		Nodes:      map[string]execution.NodeState{},
		EventPath:  layout.EventsPath,
		ReportPath: layout.ReportPath,
	}

	finish := func(status string, execErr *execution.ExecutionError) (*Result, error) {
		now := time.Now().UTC()
		rep.FinishedAt = &now
		ms := now.Sub(started).Milliseconds()
		rep.DurationMS = &ms
		rep.Status = status
		if execErr != nil {
			rep.Error = execErr
		}
		if werr := execution.WriteReport(layout.ReportPath, *rep); werr != nil && execErr == nil {
			return &Result{Report: rep, Layout: layout}, werr
		}
		_, _ = log.Append(execution.Event{RunID: runID, Type: execution.EventRunStatus, Status: status, Error: execErr})
		_ = execution.WriteReport(layout.ReportPath, *rep)
		_, _ = artifact.BuildFromReport(layout, rep, artifact.IsPinned(layout.RunDir))
		if status == execution.StatusSucceeded {
			return &Result{Report: rep, Layout: layout}, nil
		}
		if execErr != nil {
			return &Result{Report: rep, Layout: layout}, execErr
		}
		return &Result{Report: rep, Layout: layout}, fmt.Errorf("运行以状态 %s 结束", status)
	}

	_, _ = log.Append(execution.Event{RunID: runID, Type: execution.EventRunStatus, Status: execution.StatusValidating})
	if verr != nil {
		return finish(execution.StatusFailed, asExecErr("VALIDATION_FAILED", "validating", "", verr))
	}
	wf := validated.Workflow
	rep.WorkflowID = wf.WorkflowID
	rep.WorkflowName = wf.Name
	rep.Mode = wf.Execution.Mode
	if hashes, total, herr := workflow.NodeHashes(wf); herr == nil {
		rep.NodeHashes = hashes
		rep.WorkflowHash = total
	}
	layout.WorkflowID = wf.WorkflowID
	for _, n := range wf.Nodes {
		rep.Nodes[n.ID] = execution.NodeState{NodeID: n.ID, Type: n.Type, Version: n.Version, Status: execution.StatusPending}
	}
	_ = execution.WriteReport(layout.ReportPath, *rep)

	if wf.Execution.Mode != "" && wf.Execution.Mode != "debug" {
		return finish(execution.StatusFailed, &execution.ExecutionError{
			Code:    "MODE_NOT_IMPLEMENTED",
			Phase:   "compiling",
			Message: fmt.Sprintf("当前仅实现 debug 执行模式，%s 模式尚未实现，不会伪装成功", wf.Execution.Mode),
		})
	}

	_, _ = log.Append(execution.Event{RunID: runID, Type: execution.EventRunStatus, Status: execution.StatusCompiling})
	rep.Status = execution.StatusCompiling
	plan, err := compiler.BuildPlan(wf, graph, opts.Registry)
	if err != nil {
		return finish(execution.StatusFailed, asExecErr("COMPILE_FAILED", "compiling", "", err))
	}
	if len(plan.Issues) > 0 {
		return finish(execution.StatusFailed, &execution.ExecutionError{
			Code:    "NODE_NOT_EXECUTABLE",
			Phase:   "compiling",
			Message: "以下节点尚未实现执行，不会开始运行：" + joinIssues(plan.Issues),
		})
	}
	_, _ = log.Append(execution.Event{RunID: runID, Type: execution.EventRunStatus, Status: execution.StatusRunning})
	rep.Status = execution.StatusRunning
	_ = execution.WriteReport(layout.ReportPath, *rep)

	runCtx := ctx
	var cancelTimeout context.CancelFunc
	if wf.Resources.TimeoutSeconds != nil && *wf.Resources.TimeoutSeconds > 0 {
		runCtx, cancelTimeout = context.WithTimeout(ctx, time.Duration(*wf.Resources.TimeoutSeconds)*time.Second)
		defer cancelTimeout()
	}

	threads := wf.Resources.Threads
	sess, err := eng.Open(runCtx, eng.Config{
		ID:          "run-" + runID,
		WorkDir:     layout.SessionDir,
		Threads:     threads,
		MemoryLimit: wf.Resources.MemoryLimit,
		MaxTempSize: wf.Resources.MaxTempDirectorySize,
	})
	if err != nil {
		return finish(execution.StatusFailed, asExecErr("SESSION_OPEN_FAILED", "running", "", err))
	}
	defer func() {
		_ = sess.Close()
		if !opts.KeepTemp {
			_ = layout.CleanupTemp()
		}
	}()

	outputs := map[string]dataset.Outputs{} // node id -> outputs
	reused := map[string]bool{}
	if opts.Resume != nil {
		req := *opts.Resume
		if req.Workspace == "" {
			req.Workspace = opts.Workspace
		}
		plan, err := checkpoint.Prepare(wf, graph, req)
		if err != nil {
			return finish(execution.StatusFailed, asExecErr("RESUME_REJECTED", "running", "", err))
		}
		_ = plan
		rep.ParentRunID = req.ParentRunID
		rep.ResumeFrom = req.FromNode
		if err := checkpoint.AddReference(plan.ParentDir, runID); err != nil {
			return finish(execution.StatusFailed, asExecErr("RESUME_REJECTED", "running", "", err))
		}
		defer func() { _ = checkpoint.RemoveReference(plan.ParentDir, runID) }()
		for _, id := range plan.Reuse {
			n := nodeByIDMaybe(wf, id)
			if n == nil {
				continue
			}
			if err := restoreCheckpoint(runCtx, sess, layout, log, rep, *n, plan, outputs); err != nil {
				return finish(execution.StatusFailed, asExecErr("RESUME_REJECTED", "running", id, err))
			}
			reused[id] = true
		}
	}

	failed := map[string]bool{}
	canceledNodes := map[string]bool{}
	blocked := map[string]bool{}
	runFailed := false
	runCanceled := false
	var firstErr *execution.ExecutionError

	nodeByID := map[string]workflow.Node{}
	for _, n := range wf.Nodes {
		nodeByID[n.ID] = n
	}

	for _, id := range graph.Order {
		n := nodeByID[id]
		if reused[id] {
			continue
		}
		dependentsOfProblem := graph.DependsOn(id, merge(failed, canceledNodes, blocked))

		if runCanceled || runCtx.Err() != nil {
			if dependentsOfProblem {
				setNode(rep, log, runID, n, execution.StatusBlocked, "blocked", nil, &execution.ExecutionError{Code: "BLOCKED", Phase: "blocked", Message: "上游节点已失败或已取消，本节点不会执行", NodeID: id})
				blocked[id] = true
			} else if !execution.Terminal(rep.Nodes[id].Status) {
				setNode(rep, log, runID, n, execution.StatusSkipped, "skipped", nil, nil)
			}
			continue
		}
		if runFailed {
			if dependentsOfProblem {
				setNode(rep, log, runID, n, execution.StatusBlocked, "blocked", nil, &execution.ExecutionError{Code: "BLOCKED", Phase: "blocked", Message: "上游节点失败，本节点被阻塞", NodeID: id})
				blocked[id] = true
			} else {
				setNode(rep, log, runID, n, execution.StatusSkipped, "skipped", nil, nil)
			}
			continue
		}

		status, execErr := executeNode(runCtx, sess, layout, log, rep, &n, graph, outputs, opts)
		switch status {
		case execution.StatusSucceeded:
			// keep going
		case execution.StatusCanceled:
			runCanceled = true
			canceledNodes[id] = true
			if firstErr == nil {
				firstErr = execErr
			}
		default:
			runFailed = true
			failed[id] = true
			if firstErr == nil {
				firstErr = execErr
			}
		}
		_ = execution.WriteReport(layout.ReportPath, *rep)
	}

	if runCanceled || runCtx.Err() != nil {
		if firstErr == nil {
			firstErr = &execution.ExecutionError{Code: "CANCELED", Phase: "running", Message: "运行已被取消"}
		}
		return finish(execution.StatusCanceled, firstErr)
	}
	if runFailed {
		if firstErr == nil {
			firstErr = &execution.ExecutionError{Code: "RUN_FAILED", Phase: "running", Message: "运行失败"}
		}
		return finish(execution.StatusFailed, firstErr)
	}
	return finish(execution.StatusSucceeded, nil)
}

func executeNode(ctx context.Context, sess *eng.Session, layout *resource.Layout, log *execution.Log, rep *execution.Report, n *workflow.Node, graph *workflow.Graph, outputs map[string]dataset.Outputs, opts Options) (string, *execution.ExecutionError) {
	start := time.Now().UTC()
	setNode(rep, log, layout.RunID, *n, execution.StatusCompiling, "compiling", &start, nil)

	spec := node.NodeSpec{ID: n.ID, Type: n.Type, Version: n.Version, Config: n.Config}
	op, def, err := opts.Registry.NewOperator(spec)
	if err != nil {
		return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", err)
	}
	env := &node.Env{
		RunID:       layout.RunID,
		Node:        spec,
		Definition:  def,
		Session:     sess,
		WorkflowDir: opts.WorkflowDir,
		AllowedDirs: opts.AllowedDirs,
		Connections: envConnections(opts),
		AllowSQL:    opts.AllowSQL,
	}
	inputs := collectInputs(n.ID, graph, outputs)

	if mat, ok := op.(node.Materializer); ok {
		setNode(rep, log, layout.RunID, *n, execution.StatusRunning, "running", &start, nil)
		outs, err := mat.Materialize(ctx, env, inputs)
		if err != nil {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "running", err)
		}
		return materializeOutputs(ctx, sess, layout, log, rep, n, start, outs, outputs, opts)
	}

	switch def.Category {
	case node.CategorySource:
		src, ok := op.(node.Source)
		if !ok {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", fmt.Errorf("节点 %s 未实现 Source 接口", n.Type))
		}
		setNode(rep, log, layout.RunID, *n, execution.StatusRunning, "running", &start, nil)
		outs, err := src.Prepare(ctx, env)
		if err != nil {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "running", err)
		}
		return materializeOutputs(ctx, sess, layout, log, rep, n, start, outs, outputs, opts)

	case node.CategoryTransform:
		tr, ok := op.(node.Transform)
		if !ok {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", fmt.Errorf("节点 %s 未实现 Transform 接口", n.Type))
		}
		compiled, err := tr.Compile(ctx, env, inputs)
		if err != nil {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", err)
		}
		setNode(rep, log, layout.RunID, *n, execution.StatusCompiled, "compiled", &start, nil)
		if phase, msg, hook := delayedFail(op); hook {
			return failNode(ctx, rep, log, layout.RunID, *n, start, phase, fmt.Errorf("%s", msg))
		}
		setNode(rep, log, layout.RunID, *n, execution.StatusRunning, "running", &start, nil)
		setNode(rep, log, layout.RunID, *n, execution.StatusMaterializing, "materializing", &start, nil)
		outs := dataset.Outputs{}
		for port, cq := range compiled {
			if cq.SQL == "" {
				return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", fmt.Errorf("端口 %s 没有可执行查询", port))
			}
			table := eng.TableName(n.ID, port)
			if err := sess.CreateTableAs(ctx, n.ID, table, cq.SQL); err != nil {
				return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", err)
			}
			schema, err := sess.DescribeTable(ctx, n.ID, table)
			if err != nil {
				return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", err)
			}
			outs[port] = dataset.Dataset{
				ID:     n.ID + "." + port,
				Schema: schema,
				Reference: dataset.DataReference{
					Type:      dataset.RefTable,
					SessionID: sess.ID(),
					Name:      table,
				},
			}
		}
		return materializeOutputs(ctx, sess, layout, log, rep, n, start, outs, outputs, opts)

	case node.CategorySink:
		sk, ok := op.(node.Sink)
		if !ok {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", fmt.Errorf("节点 %s 未实现 Sink 接口", n.Type))
		}
		setNode(rep, log, layout.RunID, *n, execution.StatusCompiled, "compiled", &start, nil)
		setNode(rep, log, layout.RunID, *n, execution.StatusRunning, "running", &start, nil)
		res, err := sk.Write(ctx, env, inputs)
		if res != nil && res.RowCount != nil {
			st := rep.Nodes[n.ID]
			st.RowCount = res.RowCount
			rep.Nodes[n.ID] = st
		}
		if err != nil {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "running", err)
		}
		st := rep.Nodes[n.ID]
		if res != nil {
			st.RowCount = res.RowCount
		}
		st.Status = execution.StatusSucceeded
		st.Phase = "succeeded"
		end := time.Now().UTC()
		st.FinishedAt = &end
		if st.StartedAt != nil {
			ms := end.Sub(*st.StartedAt).Milliseconds()
			st.DurationMS = &ms
		}
		rep.Nodes[n.ID] = st
		metrics := map[string]any{}
		if st.RowCount != nil {
			metrics["row_count"] = *st.RowCount
		}
		_, _ = log.Append(execution.Event{RunID: layout.RunID, NodeID: n.ID, Type: execution.EventNodeStatus, Status: execution.StatusSucceeded, Metrics: metrics})
		return execution.StatusSucceeded, nil
	default:
		return failNode(ctx, rep, log, layout.RunID, *n, start, "compiling", fmt.Errorf("未知节点分类 %s", def.Category))
	}
}

func materializeOutputs(ctx context.Context, sess *eng.Session, layout *resource.Layout, log *execution.Log, rep *execution.Report, n *workflow.Node, start time.Time, outs dataset.Outputs, outputs map[string]dataset.Outputs, opts Options) (string, *execution.ExecutionError) {
	setNode(rep, log, layout.RunID, *n, execution.StatusMaterializing, "materializing", &start, nil)
	st := rep.Nodes[n.ID]
	st.Parquet = map[string]string{}
	var total *int64
	for port, ds := range outs {
		table := ds.Reference.Name
		if table == "" {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", fmt.Errorf("端口 %s 没有表引用", port))
		}
		// Ensure the official table name exists if the operator used a different name.
		official := eng.TableName(n.ID, port)
		if table != official {
			if err := sess.CreateTableAs(ctx, n.ID, official, "SELECT * FROM "+eng.MustIdent(table)); err != nil {
				return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", err)
			}
			table = official
			ds.Reference.Name = official
			outs[port] = ds
		}
		if !opts.SkipParquet {
			dest := layout.PortParquet(n.ID, port)
			if err := sess.CopyToParquet(ctx, n.ID, table, dest, "zstd"); err != nil {
				return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", err)
			}
			st.Parquet[port] = dest
		}
		count, err := sess.Count(ctx, n.ID, table)
		if err != nil {
			return failNode(ctx, rep, log, layout.RunID, *n, start, "materializing", err)
		}
		st.OutputPorts = append(st.OutputPorts, port)
		if count != nil {
			if total == nil {
				v := int64(0)
				total = &v
			}
			*total += *count
		}
	}
	outputs[n.ID] = outs
	st.RowCount = total
	st.Status = execution.StatusSucceeded
	st.Phase = "succeeded"
	end := time.Now().UTC()
	st.FinishedAt = &end
	if st.StartedAt != nil {
		ms := end.Sub(*st.StartedAt).Milliseconds()
		st.DurationMS = &ms
	}
	rep.Nodes[n.ID] = st
	metrics := map[string]any{}
	if st.RowCount != nil {
		metrics["row_count"] = *st.RowCount
	}
	_, _ = log.Append(execution.Event{RunID: layout.RunID, NodeID: n.ID, Type: execution.EventNodeStatus, Status: execution.StatusSucceeded, Metrics: metrics})
	return execution.StatusSucceeded, nil
}

func delayedFail(op node.Operator) (phase, message string, ok bool) {
	if d, yes := op.(testnodes.DelayedFail); yes {
		phase, message = d.FailAfterCompile()
		if phase != "" && message != "" {
			return phase, message, true
		}
	}
	return "", "", false
}

func collectInputs(nodeID string, graph *workflow.Graph, outputs map[string]dataset.Outputs) dataset.Inputs {
	in := dataset.Inputs{}
	for _, e := range graph.Incoming[nodeID] {
		outs, ok := outputs[e.Source]
		if !ok {
			continue
		}
		ds, ok := outs[e.SourcePort]
		if !ok {
			continue
		}
		in[e.TargetPort] = append(in[e.TargetPort], ds)
	}
	return in
}

func setNode(rep *execution.Report, log *execution.Log, runID string, n workflow.Node, status, phase string, start *time.Time, execErr *execution.ExecutionError) {
	st := rep.Nodes[n.ID]
	st.NodeID = n.ID
	st.Type = n.Type
	st.Version = n.Version
	st.Status = status
	st.Phase = phase
	if start != nil && st.StartedAt == nil && (status == execution.StatusCompiling || status == execution.StatusRunning) {
		st.StartedAt = start
	}
	if execution.Terminal(status) {
		now := time.Now().UTC()
		st.FinishedAt = &now
		if st.StartedAt != nil {
			ms := now.Sub(*st.StartedAt).Milliseconds()
			st.DurationMS = &ms
		}
	}
	st.Error = execErr
	rep.Nodes[n.ID] = st
	ev := execution.Event{RunID: runID, NodeID: n.ID, Type: execution.EventNodeStatus, Status: status, Error: execErr}
	_, _ = log.Append(ev)
}

func failNode(ctx context.Context, rep *execution.Report, log *execution.Log, runID string, n workflow.Node, start time.Time, phase string, err error) (string, *execution.ExecutionError) {
	status := execution.StatusFailed
	execErr := asExecErr("NODE_FAILED", phase, n.ID, err)
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		status = execution.StatusCanceled
		msg := "运行已被取消"
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			msg = "运行超时已被取消"
		}
		execErr = &execution.ExecutionError{Code: "CANCELED", Phase: phase, Message: msg, NodeID: n.ID}
	}
	setNode(rep, log, runID, n, status, phase, &start, execErr)
	return status, execErr
}

func asExecErr(code, phase, nodeID string, err error) *execution.ExecutionError {
	if err == nil {
		return nil
	}
	if e, ok := err.(*execution.ExecutionError); ok {
		if e.Phase == "" {
			e.Phase = phase
		}
		if e.NodeID == "" {
			e.NodeID = nodeID
		}
		return e
	}
	msg := err.Error()
	return &execution.ExecutionError{Code: code, Phase: phase, Message: msg, NodeID: nodeID}
}

func validateAndGraph(doc *workflow.Document, opts Options) (*workflow.Result, *workflow.Graph, error) {
	if opts.Registry == nil {
		return nil, nil, fmt.Errorf("未提供节点注册表")
	}
	if doc == nil {
		return nil, nil, fmt.Errorf("工作流文档为空")
	}
	dir := opts.WorkflowDir
	if dir == "" && doc.SourceDir != "" {
		dir = doc.SourceDir
	}
	res, err := workflow.ValidateDocument(doc, workflow.Options{
		Registry:    opts.Registry,
		WorkflowDir: dir,
		AllowedDirs: opts.AllowedDirs,
	})
	if err != nil {
		return nil, nil, err
	}
	graph, err := workflow.BuildGraph(res.Workflow)
	if err != nil {
		return res, nil, err
	}
	return res, graph, nil
}

func joinIssues(items []string) string {
	out := ""
	for i, s := range items {
		if i > 0 {
			out += "；"
		}
		out += s
	}
	return out
}

func merge(sets ...map[string]bool) map[string]bool {
	out := map[string]bool{}
	for _, s := range sets {
		for k, v := range s {
			if v {
				out[k] = true
			}
		}
	}
	return out
}

func envConnections(opts Options) map[string]connection.Resolved {
	return opts.Connections
}

func nodeByIDMaybe(wf *workflow.Workflow, id string) *workflow.Node {
	return wf.Node(id)
}

func restoreCheckpoint(ctx context.Context, sess *eng.Session, layout *resource.Layout, log *execution.Log, rep *execution.Report, n workflow.Node, plan *checkpoint.Plan, outputs map[string]dataset.Outputs) error {
	st := plan.Parent.Nodes[n.ID]
	outs := dataset.Outputs{}
	parquets := map[string]string{}
	var total int64
	for port, sum := range plan.ReuseChecksum[n.ID] {
		src := st.Parquet[port]
		if src == "" {
			continue
		}
		dest := layout.PortParquet(n.ID, port)
		if err := copyFile(src, dest); err != nil {
			return fmt.Errorf("复制检查点 %s.%s 失败：%w", n.ID, port, err)
		}
		table := eng.TableName(n.ID, port)
		quoted, err := eng.QuoteString(dest)
		if err != nil {
			return err
		}
		if err := sess.CreateTableAs(ctx, n.ID, table, "SELECT * FROM read_parquet("+quoted+")"); err != nil {
			return fmt.Errorf("载入检查点 %s.%s 失败：%w", n.ID, port, err)
		}
		schema, err := sess.DescribeTable(ctx, n.ID, table)
		if err != nil {
			return err
		}
		count, err := sess.Count(ctx, n.ID, table)
		if err != nil {
			return err
		}
		if count != nil {
			total += *count
		}
		_ = sum
		parquets[port] = dest
		outs[port] = dataset.Dataset{
			ID: n.ID + "." + port, Schema: schema,
			Reference: dataset.DataReference{Type: dataset.RefTable, SessionID: sess.ID(), Name: table, URI: dest},
		}
	}
	outputs[n.ID] = outs
	now := time.Now().UTC()
	rowc := total
	stNew := execution.NodeState{
		NodeID: n.ID, Type: n.Type, Version: n.Version,
		Status: execution.StatusSucceeded, Phase: "restored",
		FinishedAt: &now, RowCount: &rowc, Parquet: parquets,
	}
	for port := range parquets {
		stNew.OutputPorts = append(stNew.OutputPorts, port)
	}
	rep.Nodes[n.ID] = stNew
	_, _ = log.Append(execution.Event{RunID: layout.RunID, NodeID: n.ID, Type: execution.EventNodeStatus, Status: execution.StatusSucceeded, Metrics: map[string]any{"restored": true, "parent_run_id": plan.Parent.RunID}})
	return nil
}

func copyFile(src, dest string) error {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Close()
}
