package workflow

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/GlassETL/etl-engine/internal/node"
)

// Options controls semantic validation that goes beyond the JSON Schema.
type Options struct {
	Registry    *node.Registry
	WorkflowDir string
	AllowedDirs []string
}

// Result is a successfully validated workflow with defaults applied.
type Result struct {
	Workflow *Workflow
	Source   *Document
}

// ValidateDocument validates a loaded document against the protocol, registry and path policy.
func ValidateDocument(doc *Document, opts Options) (*Result, error) {
	if doc == nil || doc.Workflow == nil {
		return nil, Error{Code: "WORKFLOW_READ", Message: "工作流文档为空"}
	}
	if opts.Registry == nil {
		return nil, Error{Code: "SCHEMA_INTERNAL", Message: "内部错误：未提供节点注册表"}
	}

	var errs ErrorList
	errs = append(errs, validateWorkflowSchema(doc.Raw)...)

	wf := doc.Workflow
	if wf.WorkflowID == "" && !containsCode(errs, "INVALID_WORKFLOW_ID") {
		errs = append(errs, Error{Code: "INVALID_WORKFLOW_ID", Message: "必须提供稳定的 workflow_id，不能使用可变名称替代", Path: "/workflow_id"})
	}

	if err := ValidateSizeLiteral("resources.memory_limit", valueOrEmpty(wf.Resources.MemoryLimit, "skip")); err != nil && wf.Resources.MemoryLimit != "" {
		errs = append(errs, err.(Error))
	}
	if wf.Resources.MaxTempDirectorySize != "" {
		if err := ValidateSizeLiteral("resources.max_temp_directory_size", wf.Resources.MaxTempDirectorySize); err != nil {
			errs = append(errs, err.(Error))
		}
	}
	if wf.Resources.Threads < 0 {
		errs = append(errs, Error{Code: "INVALID_RESOURCE", Message: "resources.threads 必须是大于等于 1 的整数", Path: "/resources/threads"})
	}

	errs = append(errs, validateExecution(wf.Execution)...)
	if ids := wf.Execution.MaterializeNodes; len(ids) > 0 {
		have := map[string]bool{}
		for _, n := range wf.Nodes {
			have[n.ID] = true
		}
		for i, id := range ids {
			if !have[id] {
				errs = append(errs, Error{Code: "UNKNOWN_MATERIALIZE_NODE", Message: "execution.materialize_nodes 引用了不存在的节点 " + id, Path: "/execution/materialize_nodes/" + itoaIndex(i)})
			}
		}
	}
	errs = append(errs, validateRetention(wf.Retention)...)
	errs = append(errs, validateParameters(wf.Parameters)...)
	errs = append(errs, validateDAG(wf, opts.Registry)...)
	errs = append(errs, validateNodeConfigsAndPaths(wf, opts)...)

	if len(errs) > 0 {
		return nil, dedupeErrors(errs)
	}
	wf.ApplyDefaults()
	return &Result{Workflow: wf, Source: doc}, nil
}

func valueOrEmpty(v, _ string) string { return v }

func validateExecution(e Execution) ErrorList {
	var errs ErrorList
	if e.Mode != "" && !oneOf(e.Mode, "debug", "optimized", "hybrid") {
		errs = append(errs, Error{
			Code:    "INVALID_EXECUTION_MODE",
			Message: fmt.Sprintf("execution.mode %q 非法，允许的值为 debug、optimized、hybrid", e.Mode),
			Path:    "/execution/mode",
		})
	}
	if e.Materialization != "" && !oneOf(e.Materialization, "auto", "lazy", "temporary", "checkpoint") {
		errs = append(errs, Error{
			Code:    "INVALID_MATERIALIZATION",
			Message: fmt.Sprintf("execution.materialization %q 非法，允许的值为 auto、lazy、temporary、checkpoint", e.Materialization),
			Path:    "/execution/materialization",
		})
	}
	return errs
}

func validateRetention(r Retention) ErrorList {
	var errs ErrorList
	errs = append(errs, checkKeep("success", r.Success)...)
	errs = append(errs, checkKeep("failure", r.Failure)...)
	errs = append(errs, checkKeep("canceled", r.Canceled)...)
	if r.Storage.Type != "" && r.Storage.Type != "local" {
		errs = append(errs, Error{Code: "INVALID_RETENTION", Message: fmt.Sprintf("retention.storage.type %q 非法，当前仅支持 local", r.Storage.Type), Path: "/retention/storage/type"})
	}
	if r.Storage.Format != "" && r.Storage.Format != "parquet" {
		errs = append(errs, Error{Code: "INVALID_RETENTION", Message: fmt.Sprintf("retention.storage.format %q 非法，当前仅支持 parquet", r.Storage.Format), Path: "/retention/storage/format"})
	}
	if r.Storage.Compression != "" && !oneOf(r.Storage.Compression, "zstd", "snappy", "gzip", "uncompressed") {
		errs = append(errs, Error{Code: "INVALID_RETENTION", Message: fmt.Sprintf("retention.storage.compression %q 非法", r.Storage.Compression), Path: "/retention/storage/compression"})
	}
	if r.Preview.MaxRows != nil && (*r.Preview.MaxRows < 1 || *r.Preview.MaxRows > 1000) {
		errs = append(errs, Error{Code: "INVALID_RETENTION", Message: "retention.preview.max_rows 必须介于 1 和 1000 之间", Path: "/retention/preview/max_rows"})
	}
	if r.MaxBytes != nil && *r.MaxBytes < 1 {
		errs = append(errs, Error{Code: "INVALID_RETENTION", Message: "retention.max_bytes 若设置则必须大于 0", Path: "/retention/max_bytes"})
	}
	if r.MaxAge != "" {
		if _, err := time.ParseDuration(r.MaxAge); err != nil {
			errs = append(errs, Error{Code: "INVALID_RETENTION", Message: fmt.Sprintf("retention.max_age %q 非法，应为 Go duration（例如 720h）", r.MaxAge), Path: "/retention/max_age"})
		}
	}
	return errs
}

func checkKeep(kind string, p KeepPolicy) ErrorList {
	var errs ErrorList
	path := "/retention/" + kind
	if p.KeepRuns != nil && *p.KeepRuns < 0 {
		errs = append(errs, Error{
			Code:    "INVALID_RETENTION",
			Message: fmt.Sprintf("retention.%s.keep_runs 不能为负数（当前为 %d）。0 表示不保留该类未保护运行的完整产物", kind, *p.KeepRuns),
			Path:    path + "/keep_runs",
		})
	}
	if p.KeepResults != "" && !oneOf(p.KeepResults, "none", "all_completed", "checkpoints", "final") {
		errs = append(errs, Error{
			Code:    "INVALID_RETENTION",
			Message: fmt.Sprintf("retention.%s.keep_results %q 非法，允许的值为 none、all_completed、checkpoints、final", kind, p.KeepResults),
			Path:    path + "/keep_results",
		})
	}
	return errs
}

func validateNodeConfigsAndPaths(wf *Workflow, opts Options) ErrorList {
	var errs ErrorList
	cache := newNodeSchemaCache()
	allowed := normalizeAllowed(opts.WorkflowDir, opts.AllowedDirs)
	for _, n := range wf.Nodes {
		def, err := opts.Registry.Lookup(n.Type, n.Version)
		if err != nil {
			continue
		}
		errs = append(errs, validateNodeConfig(n, def, cache)...)
		paths, perr := collectPathFields(n.Config)
		if perr != nil {
			errs = append(errs, Error{Code: "INVALID_NODE_CONFIG", Message: fmt.Sprintf("节点 %s 的配置无法解析路径字段：%v", n.ID, perr), NodeID: n.ID})
			continue
		}
		for _, p := range paths {
			if _, rerr := ResolveDataPath(p, opts.WorkflowDir, allowed); rerr != nil {
				if e, ok := rerr.(Error); ok {
					e.NodeID = n.ID
					errs = append(errs, e)
				} else {
					errs = append(errs, Error{Code: "INVALID_PATH", Message: rerr.Error(), NodeID: n.ID, Path: p})
				}
			}
		}
	}
	return errs
}

func normalizeAllowed(workflowDir string, allowed []string) []string {
	var out []string
	add := func(p string) {
		if p == "" {
			return
		}
		abs, err := filepath.Abs(p)
		if err != nil {
			return
		}
		out = append(out, filepath.Clean(abs))
	}
	add(workflowDir)
	for _, p := range allowed {
		add(p)
	}
	return out
}

func oneOf(v string, allowed ...string) bool {
	for _, a := range allowed {
		if v == a {
			return true
		}
	}
	return false
}

func containsCode(errs ErrorList, code string) bool {
	for _, e := range errs {
		if e.Code == code {
			return true
		}
	}
	return false
}

func dedupeErrors(errs ErrorList) ErrorList {
	seen := make(map[string]bool, len(errs))
	out := make(ErrorList, 0, len(errs))
	for _, e := range errs {
		key := e.Code + "|" + e.Path + "|" + e.NodeID
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, e)
	}
	return out
}

func itoaIndex(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}
