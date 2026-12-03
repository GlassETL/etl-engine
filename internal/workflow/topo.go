package workflow

import "fmt"

// Graph is a validated adjacency view of a workflow.
type Graph struct {
	Incoming map[string][]Edge
	Outgoing map[string][]Edge
	Order    []string
}

// BuildGraph returns a topological order and adjacency lists.
// The workflow should already have passed DAG validation.
func BuildGraph(wf *Workflow) (*Graph, error) {
	if wf == nil {
		return nil, fmt.Errorf("工作流为空")
	}
	incoming := make(map[string][]Edge, len(wf.Nodes))
	outgoing := make(map[string][]Edge, len(wf.Nodes))
	indeg := make(map[string]int, len(wf.Nodes))
	for _, n := range wf.Nodes {
		incoming[n.ID] = nil
		outgoing[n.ID] = nil
		indeg[n.ID] = 0
	}
	for _, e := range wf.Edges {
		if _, ok := indeg[e.Source]; !ok {
			return nil, fmt.Errorf("边引用了未知节点 %s", e.Source)
		}
		if _, ok := indeg[e.Target]; !ok {
			return nil, fmt.Errorf("边引用了未知节点 %s", e.Target)
		}
		outgoing[e.Source] = append(outgoing[e.Source], e)
		incoming[e.Target] = append(incoming[e.Target], e)
		indeg[e.Target]++
	}
	var queue []string
	for _, n := range wf.Nodes {
		if indeg[n.ID] == 0 {
			queue = append(queue, n.ID)
		}
	}
	order := make([]string, 0, len(wf.Nodes))
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		order = append(order, id)
		for _, e := range outgoing[id] {
			indeg[e.Target]--
			if indeg[e.Target] == 0 {
				queue = append(queue, e.Target)
			}
		}
	}
	if len(order) != len(wf.Nodes) {
		return nil, fmt.Errorf("工作流存在环路，无法生成执行顺序")
	}
	return &Graph{Incoming: incoming, Outgoing: outgoing, Order: order}, nil
}

// DependsOn reports whether target has a directed path from any of the given node IDs.
func (g *Graph) DependsOn(target string, sources map[string]bool) bool {
	if sources[target] {
		return true
	}
	seen := map[string]bool{}
	var stack []string
	for _, e := range g.Incoming[target] {
		stack = append(stack, e.Source)
	}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		if sources[id] {
			return true
		}
		for _, e := range g.Incoming[id] {
			stack = append(stack, e.Source)
		}
	}
	return false
}

// Ancestors returns strict ancestors of id in topological order.
func (g *Graph) Ancestors(id string) []string {
	if g == nil {
		return nil
	}
	need := map[string]bool{}
	var walk func(string)
	walk = func(cur string) {
		for _, e := range g.Incoming[cur] {
			if need[e.Source] {
				continue
			}
			need[e.Source] = true
			walk(e.Source)
		}
	}
	walk(id)
	var out []string
	for _, n := range g.Order {
		if need[n] {
			out = append(out, n)
		}
	}
	return out
}
