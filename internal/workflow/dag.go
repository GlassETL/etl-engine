package workflow

import (
	"fmt"

	"github.com/GlassETL/etl-engine/internal/node"
)

func validateDAG(wf *Workflow, reg *node.Registry) ErrorList {
	var errs ErrorList
	nodes := make(map[string]Node, len(wf.Nodes))
	for i, n := range wf.Nodes {
		path := fmt.Sprintf("/nodes/%d", i)
		if _, exists := nodes[n.ID]; exists {
			errs = append(errs, Error{
				Code:    "DUPLICATE_NODE_ID",
				Message: fmt.Sprintf("节点 ID %q 重复", n.ID),
				NodeID:  n.ID,
				Path:    path + "/id",
			})
			continue
		}
		nodes[n.ID] = n
	}

	defs := make(map[string]*node.Definition, len(nodes))
	for i, n := range wf.Nodes {
		if _, seen := defs[n.ID]; seen && nodes[n.ID].Type == n.Type {
			// duplicate id already reported; still try lookup once
		}
		def, err := reg.Lookup(n.Type, n.Version)
		if err != nil {
			errs = append(errs, Error{
				Code:    "UNKNOWN_NODE_TYPE",
				Message: fmt.Sprintf("未知节点类型 %s@%d。请使用 etl nodes list 查看已注册节点", n.Type, n.Version),
				NodeID:  n.ID,
				Path:    fmt.Sprintf("/nodes/%d/type", i),
			})
			continue
		}
		defs[n.ID] = def
	}

	type edgeKey struct{ src, sp, tgt, tp string }
	seenEdges := make(map[edgeKey]int)
	incoming := make(map[string][]Edge)
	outgoing := make(map[string][]Edge)
	inCount := make(map[string]map[string]int)
	degree := make(map[string]int)
	for id := range nodes {
		incoming[id] = nil
		outgoing[id] = nil
		inCount[id] = map[string]int{}
		degree[id] = 0
	}

	for i, e := range wf.Edges {
		path := fmt.Sprintf("/edges/%d", i)
		edgeDesc := fmt.Sprintf("%s.%s -> %s.%s", e.Source, e.SourcePort, e.Target, e.TargetPort)
		if e.Source == e.Target {
			errs = append(errs, Error{
				Code:    "SELF_EDGE",
				Message: fmt.Sprintf("不允许自连接：%s", edgeDesc),
				Edge:    edgeDesc,
				Path:    path,
			})
		}
		k := edgeKey{e.Source, e.SourcePort, e.Target, e.TargetPort}
		if prev, ok := seenEdges[k]; ok {
			errs = append(errs, Error{
				Code:    "DUPLICATE_EDGE",
				Message: fmt.Sprintf("重复的边 %s（与第 %d 条边相同）", edgeDesc, prev),
				Edge:    edgeDesc,
				Path:    path,
			})
		} else {
			seenEdges[k] = i
		}
		src, srcOK := nodes[e.Source]
		tgt, tgtOK := nodes[e.Target]
		if !srcOK {
			errs = append(errs, Error{
				Code:    "UNKNOWN_EDGE_NODE",
				Message: fmt.Sprintf("边的起点 %q 不是已定义的节点", e.Source),
				Edge:    edgeDesc,
				Path:    path + "/source",
			})
		}
		if !tgtOK {
			errs = append(errs, Error{
				Code:    "UNKNOWN_EDGE_NODE",
				Message: fmt.Sprintf("边的终点 %q 不是已定义的节点", e.Target),
				Edge:    edgeDesc,
				Path:    path + "/target",
			})
		}
		if srcOK {
			if def, ok := defs[src.ID]; ok {
				if _, exists := def.Output(e.SourcePort); !exists {
					errs = append(errs, Error{
						Code:    "UNKNOWN_PORT",
						Message: fmt.Sprintf("节点 %s（%s）没有名为 %q 的输出端口", src.ID, src.Type, e.SourcePort),
						NodeID:  src.ID,
						Edge:    edgeDesc,
						Path:    path + "/source_port",
					})
				}
			}
		}
		if tgtOK {
			if def, ok := defs[tgt.ID]; ok {
				port, exists := def.Input(e.TargetPort)
				if !exists {
					errs = append(errs, Error{
						Code:    "UNKNOWN_PORT",
						Message: fmt.Sprintf("节点 %s（%s）没有名为 %q 的输入端口", tgt.ID, tgt.Type, e.TargetPort),
						NodeID:  tgt.ID,
						Edge:    edgeDesc,
						Path:    path + "/target_port",
					})
				} else {
					inCount[tgt.ID][e.TargetPort]++
					if !port.Multiple && inCount[tgt.ID][e.TargetPort] > 1 {
						errs = append(errs, Error{
							Code:    "PORT_ARITY",
							Message: fmt.Sprintf("节点 %s 的输入端口 %q 不接受多条连线", tgt.ID, e.TargetPort),
							NodeID:  tgt.ID,
							Edge:    edgeDesc,
							Path:    path + "/target_port",
						})
					}
				}
			}
		}
		if srcOK && tgtOK && e.Source != e.Target {
			outgoing[e.Source] = append(outgoing[e.Source], e)
			incoming[e.Target] = append(incoming[e.Target], e)
			degree[e.Source]++
			degree[e.Target]++
		}
	}

	for id, n := range nodes {
		def, ok := defs[id]
		if !ok {
			continue
		}
		for _, port := range def.Inputs {
			if !port.Required {
				continue
			}
			if inCount[id][port.Name] < 1 {
				errs = append(errs, Error{
					Code:    "MISSING_REQUIRED_PORT",
					Message: fmt.Sprintf("节点 %s（%s）的必填输入端口 %q（%s）未连接", id, n.Type, port.Name, port.TitleZH),
					NodeID:  id,
					Path:    "/edges",
				})
			}
		}
	}

	// Isolated nodes: degree 0, except a single-node workflow.
	if len(nodes) > 1 {
		for id, d := range degree {
			if d == 0 {
				errs = append(errs, Error{
					Code:    "ISOLATED_NODE",
					Message: fmt.Sprintf("节点 %s 没有连线，属于孤立节点", id),
					NodeID:  id,
				})
			}
		}
	}

	if comps := weaklyConnectedComponents(nodes, incoming, outgoing); len(nodes) > 1 && len(comps) > 1 {
		for _, comp := range comps {
			errs = append(errs, Error{
				Code:    "DISCONNECTED_GRAPH",
				Message: fmt.Sprintf("工作流存在互不连通的子图，其中一个包含节点：%s", joinIDs(comp)),
			})
		}
	}

	if cycle := findCycle(nodes, incoming, outgoing); len(cycle) > 0 {
		errs = append(errs, Error{
			Code:    "CYCLE_DETECTED",
			Message: fmt.Sprintf("工作流存在环路：%s", stringsJoin(cycle, " -> ")),
		})
	}

	return errs
}

func weaklyConnectedComponents(nodes map[string]Node, incoming, outgoing map[string][]Edge) [][]string {
	adj := make(map[string][]string, len(nodes))
	for id := range nodes {
		for _, e := range outgoing[id] {
			adj[id] = append(adj[id], e.Target)
			adj[e.Target] = append(adj[e.Target], id)
		}
		for _, e := range incoming[id] {
			adj[id] = append(adj[id], e.Source)
			adj[e.Source] = append(adj[e.Source], id)
		}
	}
	seen := make(map[string]bool, len(nodes))
	var comps [][]string
	for id := range nodes {
		if seen[id] {
			continue
		}
		var stack []string
		var comp []string
		stack = append(stack, id)
		seen[id] = true
		for len(stack) > 0 {
			n := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			comp = append(comp, n)
			for _, next := range adj[n] {
				if !seen[next] {
					seen[next] = true
					stack = append(stack, next)
				}
			}
		}
		comps = append(comps, comp)
	}
	return comps
}

func findCycle(nodes map[string]Node, incoming, outgoing map[string][]Edge) []string {
	indeg := make(map[string]int, len(nodes))
	for id := range nodes {
		indeg[id] = len(incoming[id])
	}
	var queue []string
	for id, d := range indeg {
		if d == 0 {
			queue = append(queue, id)
		}
	}
	visited := 0
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		visited++
		for _, e := range outgoing[n] {
			indeg[e.Target]--
			if indeg[e.Target] == 0 {
				queue = append(queue, e.Target)
			}
		}
	}
	if visited == len(nodes) {
		return nil
	}
	// Reconstruct one cycle from remaining nodes with incoming edges.
	remain := map[string]bool{}
	for id, d := range indeg {
		if d > 0 {
			remain[id] = true
		}
	}
	for start := range remain {
		path := []string{start}
		seen := map[string]int{start: 0}
		cur := start
		for {
			var next string
			for _, e := range outgoing[cur] {
				if remain[e.Target] {
					next = e.Target
					break
				}
			}
			if next == "" {
				break
			}
			if idx, ok := seen[next]; ok {
				cycle := append(path[idx:], next)
				return cycle
			}
			seen[next] = len(path)
			path = append(path, next)
			cur = next
		}
	}
	ids := make([]string, 0, len(remain))
	for id := range remain {
		ids = append(ids, id)
	}
	return ids
}

func joinIDs(ids []string) string {
	return stringsJoin(ids, ", ")
}

func stringsJoin(parts []string, sep string) string {
	if len(parts) == 0 {
		return ""
	}
	n := len(sep) * (len(parts) - 1)
	for _, p := range parts {
		n += len(p)
	}
	b := make([]byte, 0, n)
	for i, p := range parts {
		if i > 0 {
			b = append(b, sep...)
		}
		b = append(b, p...)
	}
	return string(b)
}
