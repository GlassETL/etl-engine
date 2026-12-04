package executor

import (
	"strings"

	"github.com/GlassETL/etl-engine/internal/workflow"
)

// fragmentPlan describes how optimized/hybrid runs group nodes and where files are kept.
type fragmentPlan struct {
	WriteParquet map[string]bool
	SegmentID    map[string]string
}

func planFragments(wf *workflow.Workflow, graph *workflow.Graph) fragmentPlan {
	p := fragmentPlan{
		WriteParquet: map[string]bool{},
		SegmentID:    map[string]string{},
	}
	if wf == nil || graph == nil {
		return p
	}
	forced := map[string]bool{}
	for _, id := range wf.Execution.MaterializeNodes {
		forced[id] = true
	}
	byID := map[string]workflow.Node{}
	for _, n := range wf.Nodes {
		byID[n.ID] = n
	}
	for _, n := range wf.Nodes {
		if shouldWriteParquet(wf, n, graph, forced, byID) {
			p.WriteParquet[n.ID] = true
		}
	}
	segN := 0
	current := ""
	for _, id := range graph.Order {
		n := byID[id]
		startNew := current == "" || p.WriteParquet[id] || isSegmentBoundary(n) || len(graph.Incoming[id]) != 1
		if !startNew {
			// continue only if the single upstream is in the same open segment
			up := graph.Incoming[id][0].Source
			if p.SegmentID[up] == "" || p.WriteParquet[up] {
				startNew = true
			} else {
				p.SegmentID[id] = p.SegmentID[up]
			}
		}
		if startNew {
			segN++
			current = "seg-" + itoa(segN)
			p.SegmentID[id] = current
		}
	}
	return p
}

func shouldWriteParquet(wf *workflow.Workflow, n workflow.Node, graph *workflow.Graph, forced map[string]bool, byID map[string]workflow.Node) bool {
	if strings.HasPrefix(n.Type, "sink.") {
		return false
	}
	mode := wf.Execution.Mode
	mat := wf.Execution.Materialization
	if mode == "" || mode == "debug" {
		if mat == "lazy" {
			return forced[n.ID] || isExternalIO(n.Type) || isMultiOutput(n.Type) || feedsSinkOrBoundary(n.ID, graph, byID)
		}
		return true
	}
	// optimized / hybrid: keep files only at consistency or requested boundaries.
	if forced[n.ID] {
		return true
	}
	if isExternalIO(n.Type) || isMultiOutput(n.Type) {
		return true
	}
	if mode == "hybrid" && len(graph.Outgoing[n.ID]) > 1 {
		return true
	}
	return feedsSinkOrBoundary(n.ID, graph, byID)
}

func feedsSinkOrBoundary(id string, graph *workflow.Graph, byID map[string]workflow.Node) bool {
	for _, e := range graph.Outgoing[id] {
		tgt, ok := byID[e.Target]
		if !ok {
			continue
		}
		if strings.HasPrefix(tgt.Type, "sink.") || isExternalIO(tgt.Type) || isMultiOutput(tgt.Type) || !isMergeableTransform(tgt.Type) {
			return true
		}
	}
	return false
}

func isSegmentBoundary(n workflow.Node) bool {
	return strings.HasPrefix(n.Type, "sink.") || isExternalIO(n.Type) || isMultiOutput(n.Type) || !isMergeableTransform(n.Type) && !strings.HasPrefix(n.Type, "source.")
}

func isMergeableTransform(typ string) bool {
	switch typ {
	case "transform.filter", "transform.select", "transform.rename", "transform.cast",
		"transform.expression", "transform.aggregate", "transform.limit", "transform.sort",
		"transform.distinct", "transform.sql", "transform.join", "transform.union":
		return true
	default:
		return false
	}
}

func isExternalIO(typ string) bool {
	switch typ {
	case "source.mysql", "source.mongodb", "source.feishu_bitable", "source.feishu_sheet",
		"source.s3", "sink.s3", "sink.clickhouse":
		return true
	default:
		return false
	}
}

func isMultiOutput(typ string) bool {
	return typ == "transform.allocation"
}

func itoa(n int) string {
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
