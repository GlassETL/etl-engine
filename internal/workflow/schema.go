package workflow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/schemas"
)

var (
	workflowSchemaOnce sync.Once
	workflowSchema     *jsonschema.Schema
	workflowSchemaErr  error
)

func compileWorkflowSchema() (*jsonschema.Schema, error) {
	workflowSchemaOnce.Do(func() {
		raw, err := schemas.FS.ReadFile(schemas.WorkflowSchemaFile)
		if err != nil {
			workflowSchemaErr = fmt.Errorf("读取工作流 JSON Schema 失败：%w", err)
			return
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			workflowSchemaErr = fmt.Errorf("解析工作流 JSON Schema 失败：%w", err)
			return
		}
		compiler := jsonschema.NewCompiler()
		if err := compiler.AddResource("https://glassetl.dev/schemas/workflow/v1.json", doc); err != nil {
			workflowSchemaErr = err
			return
		}
		workflowSchema, workflowSchemaErr = compiler.Compile("https://glassetl.dev/schemas/workflow/v1.json")
	})
	return workflowSchema, workflowSchemaErr
}

func validateWorkflowSchema(raw any) ErrorList {
	sch, err := compileWorkflowSchema()
	if err != nil {
		return ErrorList{{Code: "SCHEMA_INTERNAL", Message: err.Error()}}
	}
	if err := sch.Validate(raw); err != nil {
		return translateSchemaError("", "", err)
	}
	return nil
}

func validateNodeConfig(n Node, def *node.Definition, cache *nodeSchemaCache) ErrorList {
	if def == nil {
		return nil
	}
	sch, err := cache.compile(def)
	if err != nil {
		return ErrorList{{
			Code:    "SCHEMA_INTERNAL",
			Message: fmt.Sprintf("节点 %s 的配置 Schema 无法编译：%v", n.Type, err),
			NodeID:  n.ID,
		}}
	}
	var inst any
	dec := json.NewDecoder(bytes.NewReader(n.Config))
	dec.UseNumber()
	if err := dec.Decode(&inst); err != nil {
		return ErrorList{{
			Code:    "INVALID_NODE_CONFIG",
			Message: fmt.Sprintf("节点 %s 的 config 不是合法 JSON 对象：%v", n.ID, err),
			NodeID:  n.ID,
			Path:    "/config",
		}}
	}
	if err := sch.Validate(inst); err != nil {
		return translateSchemaError(n.ID, "/config", err)
	}
	return nil
}

type nodeSchemaCache struct {
	mu       sync.Mutex
	compiled map[string]*jsonschema.Schema
}

func newNodeSchemaCache() *nodeSchemaCache {
	return &nodeSchemaCache{compiled: map[string]*jsonschema.Schema{}}
}

func (c *nodeSchemaCache) compile(def *node.Definition) (*jsonschema.Schema, error) {
	key := fmt.Sprintf("%s@%d", def.Type, def.Version)
	c.mu.Lock()
	defer c.mu.Unlock()
	if sch, ok := c.compiled[key]; ok {
		return sch, nil
	}
	url := fmt.Sprintf("https://glassetl.dev/schemas/nodes/%s.v%d.json", def.Type, def.Version)
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(def.ConfigSchema))
	if err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	if err := compiler.AddResource(url, doc); err != nil {
		return nil, err
	}
	sch, err := compiler.Compile(url)
	if err != nil {
		return nil, err
	}
	c.compiled[key] = sch
	return sch, nil
}

func translateSchemaError(nodeID, prefix string, err error) ErrorList {
	var verr *jsonschema.ValidationError
	if !asValidationError(err, &verr) {
		return ErrorList{{Code: "INVALID_WORKFLOW", Message: err.Error(), NodeID: nodeID}}
	}
	leaves := flattenValidation(verr)
	if len(leaves) == 0 {
		leaves = []*jsonschema.ValidationError{verr}
	}
	var errs ErrorList
	for _, item := range leaves {
		loc := instanceLocation(item)
		if prefix != "" {
			loc = prefix + loc
		}
		code, msg := classifySchemaIssue(loc, item)
		errs = append(errs, Error{Code: code, Message: msg, NodeID: nodeID, Path: loc})
	}
	return errs
}

func asValidationError(err error, target **jsonschema.ValidationError) bool {
	if err == nil {
		return false
	}
	if v, ok := err.(*jsonschema.ValidationError); ok {
		*target = v
		return true
	}
	return false
}

func flattenValidation(err *jsonschema.ValidationError) []*jsonschema.ValidationError {
	if err == nil {
		return nil
	}
	if len(err.Causes) == 0 {
		return []*jsonschema.ValidationError{err}
	}
	var out []*jsonschema.ValidationError
	for _, c := range err.Causes {
		out = append(out, flattenValidation(c)...)
	}
	return out
}

func instanceLocation(err *jsonschema.ValidationError) string {
	if err == nil || len(err.InstanceLocation) == 0 {
		return ""
	}
	var b strings.Builder
	for _, tok := range err.InstanceLocation {
		b.WriteByte('/')
		escaped := strings.ReplaceAll(tok, "~", "~0")
		escaped = strings.ReplaceAll(escaped, "/", "~1")
		b.WriteString(escaped)
	}
	return b.String()
}

func classifySchemaIssue(loc string, err *jsonschema.ValidationError) (string, string) {
	text := ""
	if err != nil {
		text = err.Error()
	}
	lower := strings.ToLower(loc + " " + text)
	switch {
	case strings.Contains(loc, "workflow_id"):
		return "INVALID_WORKFLOW_ID", "workflow_id 缺失或格式非法：必须以字母开头，只能包含字母、数字、下划线或连字符，且长度不超过 128"
	case strings.Contains(loc, "keep_runs"):
		return "INVALID_RETENTION", "保留次数 keep_runs 必须是大于等于 0 的整数，负数不被接受"
	case strings.Contains(loc, "keep_results"):
		return "INVALID_RETENTION", "keep_results 只能是 none、all_completed、checkpoints 或 final"
	case strings.Contains(loc, "execution") && strings.Contains(lower, "mode"):
		return "INVALID_EXECUTION_MODE", "execution.mode 非法，允许的值为 debug、optimized、hybrid"
	case strings.Contains(loc, "materialization"):
		return "INVALID_MATERIALIZATION", "execution.materialization 非法，允许的值为 auto、lazy、temporary、checkpoint"
	case strings.HasSuffix(loc, "/version") && !strings.Contains(loc, "nodes"):
		return "INVALID_VERSION", "工作流协议 version 必须为整数 1"
	case strings.Contains(loc, "parameters"):
		return "INVALID_PARAMETER", "参数定义非法：必须包含明确类型（string、integer、decimal、boolean、date、timestamp）"
	case strings.Contains(lower, "required"):
		return "MISSING_FIELD", fmt.Sprintf("缺少必填字段：%s", displayPath(loc, text))
	case strings.Contains(loc, "/config") || strings.Contains(loc, "config"):
		return "INVALID_NODE_CONFIG", fmt.Sprintf("节点配置不符合 Schema：%s", shortSchemaMessage(err))
	default:
		return "INVALID_WORKFLOW", fmt.Sprintf("工作流字段 %s 不符合协议：%s", displayPath(loc, ""), shortSchemaMessage(err))
	}
}

func displayPath(loc, fallback string) string {
	if loc != "" {
		return loc
	}
	return fallback
}

func shortSchemaMessage(err *jsonschema.ValidationError) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	msg = strings.ReplaceAll(msg, "\n", " ")
	if len(msg) > 240 {
		return msg[:240] + "…"
	}
	return msg
}
