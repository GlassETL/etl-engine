package checkpoint

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

// Request describes a resume from a parent run.
type Request struct {
	ParentRunID      string
	Workspace        string
	FromNode         string
	AllowReplaySinks bool
}

// Plan is a verified reuse plan. It does not execute anything.
type Plan struct {
	Parent        *execution.Report
	ParentDir     string
	Reuse         []string
	StartFrom     string
	ParentHash    string
	CurrentHash   string
	ReuseChecksum map[string]map[string]string
}

// Prepare validates the parent run and returns nodes that may be reused (strict ancestors of FromNode).
func Prepare(wf *workflow.Workflow, graph *workflow.Graph, req Request) (*Plan, error) {
	if req.ParentRunID == "" || req.FromNode == "" {
		return nil, fmt.Errorf("恢复需要父运行编号和起始节点")
	}
	if wf == nil || graph == nil {
		return nil, fmt.Errorf("工作流或拓扑为空")
	}
	if wf.Node(req.FromNode) == nil {
		return nil, fmt.Errorf("起始节点 %s 不在当前工作流中", req.FromNode)
	}
	parentDir := artifact.RunDir(req.Workspace, wf.WorkflowID, req.ParentRunID)
	rep, err := execution.ReadReport(filepath.Join(parentDir, "report.json"))
	if err != nil {
		return nil, fmt.Errorf("无法读取父运行报告：%w", err)
	}
	if rep.WorkflowID != wf.WorkflowID {
		return nil, fmt.Errorf("父运行属于工作流 %s，与当前 %s 不一致", rep.WorkflowID, wf.WorkflowID)
	}
	hashes, total, err := workflow.NodeHashes(wf)
	if err != nil {
		return nil, err
	}
	man, err := artifact.Load(filepath.Join(parentDir, "manifest.json"))
	if err != nil {
		return nil, fmt.Errorf("无法读取父运行产物清单：%w", err)
	}
	itemOf := map[string]artifact.Item{}
	for _, it := range man.Items {
		itemOf[it.NodeID+"\x00"+it.Port] = it
	}

	ancestors := graph.Ancestors(req.FromNode)
	reuse := make([]string, 0, len(ancestors))
	checks := map[string]map[string]string{}
	for _, id := range ancestors {
		st, ok := rep.Nodes[id]
		if !ok || st.Status != execution.StatusSucceeded {
			return nil, fmt.Errorf("父运行中节点 %s 未成功完成，不能作为恢复检查点", id)
		}
		parentHash := ""
		if rep.NodeHashes != nil {
			parentHash = rep.NodeHashes[id]
		}
		if parentHash == "" || parentHash != hashes[id] {
			return nil, fmt.Errorf("节点 %s 的类型、版本或配置已变化，相关检查点已失效，不能恢复。请从更早的节点重新运行，或发起一次完整运行", id)
		}
		ports := append([]string{}, st.OutputPorts...)
		if len(ports) == 0 {
			for port := range st.Parquet {
				ports = append(ports, port)
			}
		}
		if len(ports) == 0 {
			return nil, fmt.Errorf("父运行节点 %s 没有可恢复的端口产物", id)
		}
		checks[id] = map[string]string{}
		for _, port := range ports {
			it, ok := itemOf[id+"\x00"+port]
			uri := st.Parquet[port]
			if uri == "" && ok {
				uri = it.URI
			}
			if uri == "" {
				return nil, fmt.Errorf("父运行节点 %s 端口 %s 缺少 Parquet 路径", id, port)
			}
			if _, err := os.Stat(uri); err != nil {
				return nil, fmt.Errorf("父运行节点 %s 端口 %s 的产物不可用：%w", id, port, err)
			}
			sum, err := sha256File(uri)
			if err != nil {
				return nil, fmt.Errorf("无法校验 %s.%s：%w", id, port, err)
			}
			if ok && it.Checksum != "" && it.Checksum != sum {
				return nil, fmt.Errorf("节点 %s 端口 %s 的校验和与清单不一致，拒绝恢复", id, port)
			}
			checks[id][port] = sum
		}
		reuse = append(reuse, id)
	}

	if !req.AllowReplaySinks {
		for _, id := range remainingNodes(graph, req.FromNode) {
			n := wf.Node(id)
			if n != nil && n.Type == "sink.clickhouse" {
				return nil, fmt.Errorf("恢复范围包含 ClickHouse 输出节点 %s。已确认或状态不确定的写入不会自动重放，请去掉该节点、改为文件输出，或显式使用 --replay-sinks 并自行确认目标表", id)
			}
		}
	}

	return &Plan{
		Parent:        rep,
		ParentDir:     parentDir,
		Reuse:         reuse,
		StartFrom:     req.FromNode,
		ParentHash:    rep.WorkflowHash,
		CurrentHash:   total,
		ReuseChecksum: checks,
	}, nil
}

func remainingNodes(graph *workflow.Graph, from string) []string {
	include := map[string]bool{from: true}
	changed := true
	for changed {
		changed = false
		for _, edges := range graph.Outgoing {
			for _, e := range edges {
				if include[e.Source] && !include[e.Target] {
					include[e.Target] = true
					changed = true
				}
			}
		}
	}
	ids := make([]string, 0, len(include))
	for id := range include {
		ids = append(ids, id)
	}
	return ids
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func ReferenceFile(parentDir, childRunID string) string {
	return filepath.Join(parentDir, "references", childRunID)
}

func AddReference(parentDir, childRunID string) error {
	if err := os.MkdirAll(filepath.Join(parentDir, "references"), 0o755); err != nil {
		return err
	}
	return os.WriteFile(ReferenceFile(parentDir, childRunID), []byte(childRunID+"\n"), 0o644)
}

func RemoveReference(parentDir, childRunID string) error {
	err := os.Remove(ReferenceFile(parentDir, childRunID))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func IsReferenced(runDir string) bool {
	entries, err := os.ReadDir(filepath.Join(runDir, "references"))
	if err != nil {
		return false
	}
	for _, e := range entries {
		if !e.IsDir() {
			return true
		}
	}
	return false
}
