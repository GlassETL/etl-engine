package compiler

import (
	"fmt"

	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

// Plan is the execution plan for a validated workflow. Compiling a plan is not success of computation.
type Plan struct {
	WorkflowID      string   `json:"workflow_id"`
	Mode            string   `json:"mode"`
	Materialization string   `json:"materialization"`
	Order           []string `json:"order"`
	Steps           []Step   `json:"steps"`
	Issues          []string `json:"issues,omitempty"`
}

// Step describes what the executor will do for one node.
type Step struct {
	NodeID     string `json:"node_id"`
	Type       string `json:"type"`
	Version    int    `json:"version"`
	Category   string `json:"category"`
	Action     string `json:"action"`
	Executable bool   `json:"executable"`
	Note       string `json:"note,omitempty"`
}

// BuildPlan constructs a debug-mode plan from a validated workflow.
func BuildPlan(wf *workflow.Workflow, graph *workflow.Graph, reg *node.Registry) (*Plan, error) {
	if wf == nil || graph == nil || reg == nil {
		return nil, fmt.Errorf("编译计划缺少工作流、图或注册表")
	}
	plan := &Plan{
		WorkflowID:      wf.WorkflowID,
		Mode:            wf.Execution.Mode,
		Materialization: wf.Execution.Materialization,
		Order:           append([]string(nil), graph.Order...),
	}
	for _, id := range graph.Order {
		var n *workflow.Node
		for i := range wf.Nodes {
			if wf.Nodes[i].ID == id {
				n = &wf.Nodes[i]
				break
			}
		}
		if n == nil {
			return nil, fmt.Errorf("计划中的节点 %s 不存在", id)
		}
		def, err := reg.Lookup(n.Type, n.Version)
		if err != nil {
			return nil, err
		}
		step := Step{
			NodeID:   n.ID,
			Type:     n.Type,
			Version:  n.Version,
			Category: def.Category,
		}
		switch def.Category {
		case node.CategorySource:
			step.Action = "prepare"
		case node.CategoryTransform:
			step.Action = "transform"
		case node.CategorySink:
			step.Action = "sink"
		default:
			step.Action = "unknown"
		}
		if reg.HasFactory(n.Type, n.Version) {
			step.Executable = true
		} else {
			step.Executable = false
			step.Note = fmt.Sprintf("节点 %s@%d 尚未实现执行", n.Type, n.Version)
			plan.Issues = append(plan.Issues, fmt.Sprintf("节点 %s（%s@%d）尚未实现执行", n.ID, n.Type, n.Version))
		}
		plan.Steps = append(plan.Steps, step)
	}
	return plan, nil
}
