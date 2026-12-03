package retention

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/checkpoint"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

// Candidate is one run considered by a prune plan.
type Candidate struct {
	RunID      string     `json:"run_id"`
	Status     string     `json:"status"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	Pinned     bool       `json:"pinned"`
	Keep       bool       `json:"keep"`
	Reason     string     `json:"reason"`
	RunDir     string     `json:"run_dir"`
}

// Plan is a dry-run or executable cleanup plan for one workflow_id.
type Plan struct {
	WorkflowID   string      `json:"workflow_id"`
	KeepSuccess  int         `json:"keep_success"`
	KeepFailure  int         `json:"keep_failure"`
	KeepCanceled int         `json:"keep_canceled"`
	Candidates   []Candidate `json:"candidates"`
}

// Options controls prune.
type Options struct {
	Workspace  string
	WorkflowID string
	Retention  workflow.Retention
	DryRun     bool
}

// BuildPlan lists runs under a workflow and marks which artifact sets may be deleted.
func BuildPlan(opts Options) (*Plan, error) {
	if opts.Workspace == "" || opts.WorkflowID == "" {
		return nil, fmt.Errorf("workspace 与 workflow_id 不能为空")
	}
	ret := opts.Retention
	// Apply defaults if the caller did not fill them.
	dummy := workflow.Workflow{Retention: ret}
	dummy.ApplyDefaults()
	ret = dummy.Retention
	keepS, keepF, keepC := *ret.Success.KeepRuns, *ret.Failure.KeepRuns, *ret.Canceled.KeepRuns

	root := filepath.Join(opts.Workspace, "artifacts", "workflows", opts.WorkflowID, "runs")
	entries, err := os.ReadDir(root)
	if err != nil {
		if os.IsNotExist(err) {
			return &Plan{WorkflowID: opts.WorkflowID, KeepSuccess: keepS, KeepFailure: keepF, KeepCanceled: keepC}, nil
		}
		return nil, err
	}

	type rec struct {
		cand Candidate
	}
	var succ, fail, canc, other []Candidate
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		runDir := filepath.Join(root, e.Name())
		rep, err := execution.ReadReport(filepath.Join(runDir, "report.json"))
		if err != nil {
			other = append(other, Candidate{RunID: e.Name(), RunDir: runDir, Keep: true, Reason: "缺少或无法读取报告，跳过清理"})
			continue
		}
		c := Candidate{
			RunID:      rep.RunID,
			Status:     rep.Status,
			FinishedAt: rep.FinishedAt,
			Pinned:     artifact.IsPinned(runDir),
			RunDir:     runDir,
			Keep:       true,
		}
		if c.Pinned {
			c.Reason = "已锁定，不占用普通配额"
			other = append(other, c)
			continue
		}
		if checkpoint.IsReferenced(runDir) {
			c.Reason = "正被恢复运行引用，禁止清理"
			other = append(other, c)
			continue
		}
		if !execution.Terminal(rep.Status) || rep.Status == execution.StatusBlocked || rep.Status == execution.StatusSkipped {
			c.Reason = "运行尚未以成功/失败/取消终结，禁止清理"
			other = append(other, c)
			continue
		}
		switch rep.Status {
		case execution.StatusSucceeded:
			succ = append(succ, c)
		case execution.StatusFailed:
			fail = append(fail, c)
		case execution.StatusCanceled:
			canc = append(canc, c)
		default:
			c.Reason = "非产物保留分组中的终态，保留运行记录"
			other = append(other, c)
		}
	}
	sortGroup := func(list []Candidate) {
		sort.Slice(list, func(i, j int) bool {
			ti, tj := time.Time{}, time.Time{}
			if list[i].FinishedAt != nil {
				ti = *list[i].FinishedAt
			}
			if list[j].FinishedAt != nil {
				tj = *list[j].FinishedAt
			}
			if !ti.Equal(tj) {
				return ti.After(tj)
			}
			return list[i].RunID > list[j].RunID
		})
	}
	mark := func(list []Candidate, keep int, kind string) []Candidate {
		sortGroup(list)
		for i := range list {
			if i < keep {
				list[i].Keep = true
				list[i].Reason = fmt.Sprintf("属于最近 %d 次%s结果", keep, kind)
			} else {
				list[i].Keep = false
				list[i].Reason = fmt.Sprintf("超出最近 %d 次%s结果，可清理计算产物（运行记录保留）", keep, kind)
			}
		}
		return list
	}
	succ = mark(succ, keepS, "成功")
	fail = mark(fail, keepF, "失败")
	canc = mark(canc, keepC, "取消")
	plan := &Plan{WorkflowID: opts.WorkflowID, KeepSuccess: keepS, KeepFailure: keepF, KeepCanceled: keepC}
	plan.Candidates = append(plan.Candidates, succ...)
	plan.Candidates = append(plan.Candidates, fail...)
	plan.Candidates = append(plan.Candidates, canc...)
	plan.Candidates = append(plan.Candidates, other...)
	return plan, nil
}

// Apply deletes calculation artifacts for runs not kept. It is idempotent and never
// deletes report.json, events.jsonl, pin files, user input directories, or business sink paths.
func Apply(plan *Plan) (int, error) {
	if plan == nil {
		return 0, fmt.Errorf("清理计划为空")
	}
	cleaned := 0
	for _, c := range plan.Candidates {
		if c.Keep {
			continue
		}
		nodesDir := filepath.Join(c.RunDir, "nodes")
		manPath := filepath.Join(c.RunDir, "manifest.json")
		man, _ := artifact.Load(manPath)
		if man != nil {
			for i := range man.Items {
				man.Items[i].State = artifact.StateDeleting
			}
			_ = artifact.Save(manPath, man)
		}
		if err := os.RemoveAll(nodesDir); err != nil {
			return cleaned, fmt.Errorf("清理运行 %s 的产物失败：%w", c.RunID, err)
		}
		if man != nil {
			for i := range man.Items {
				man.Items[i].State = artifact.StateExpired
			}
			_ = artifact.Save(manPath, man)
		} else {
			// still record expiration if we can
			_ = artifact.Save(manPath, &artifact.Manifest{WorkflowID: plan.WorkflowID, RunID: c.RunID, Status: c.Status, Items: nil})
		}
		cleaned++
	}
	return cleaned, nil
}
