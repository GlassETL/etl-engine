package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/artifact"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/preview"
	"github.com/GlassETL/etl-engine/internal/retention"
)

func newRunsCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "runs",
		Short: "查看已结束运行的报告与事件",
	}
	cmd.AddCommand(newRunsInspectCommand(stdout, stderr))
	cmd.AddCommand(newRunsListCommand(stdout))
	cmd.AddCommand(newRunsPreviewCommand(stdout, stderr))
	cmd.AddCommand(newRunsPinCommand(true, stdout))
	cmd.AddCommand(newRunsPinCommand(false, stdout))
	return cmd
}

func newRunsInspectCommand(stdout, stderr io.Writer) *cobra.Command {
	var workspace string
	var workflowID string
	var events bool
	cmd := &cobra.Command{
		Use:   "inspect <run-id>",
		Short: "读取某次运行的 report.json，并可选重读 events.jsonl",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			runID := args[0]
			if workflowID == "" {
				return fmt.Errorf("请使用 --workflow 指定稳定的 workflow_id")
			}
			runDir := filepath.Join(workspace, "artifacts", "workflows", workflowID, "runs", runID)
			rep, err := execution.ReadReport(filepath.Join(runDir, "report.json"))
			if err != nil {
				return fmt.Errorf("无法读取报告：%w", err)
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(rep); err != nil {
				return err
			}
			if events {
				list, err := execution.ReadEvents(filepath.Join(runDir, "events.jsonl"))
				if err != nil {
					return err
				}
				fmt.Fprintf(stderr, "已重读 %d 条事件，序号从 %d 到 %d。\n", len(list), firstSeq(list), lastSeq(list))
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&workflowID, "workflow", "", "稳定 workflow_id")
	cmd.Flags().BoolVar(&events, "events", false, "同时重读 events.jsonl 并校验序号")
	return cmd
}

func firstSeq(events []execution.Event) uint64 {
	if len(events) == 0 {
		return 0
	}
	return events[0].Sequence
}

func lastSeq(events []execution.Event) uint64 {
	if len(events) == 0 {
		return 0
	}
	return events[len(events)-1].Sequence
}

func newRunsListCommand(stdout io.Writer) *cobra.Command {
	var workspace, workflowID string
	cmd := &cobra.Command{
		Use:   "list",
		Short: "列出某工作流的历史运行（按终结时间）",
		RunE: func(cmd *cobra.Command, args []string) error {
			if workflowID == "" {
				return fmt.Errorf("请使用 --workflow 指定稳定的 workflow_id")
			}
			plan, err := retention.BuildPlan(retention.Options{Workspace: workspace, WorkflowID: workflowID})
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(plan.Candidates)
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&workflowID, "workflow", "", "稳定 workflow_id")
	return cmd
}

func newRunsPreviewCommand(stdout, stderr io.Writer) *cobra.Command {
	var workspace, workflowID, nodeID, port string
	var limit int
	cmd := &cobra.Command{
		Use:   "preview <run-id>",
		Short: "从已提交产物读取历史预览，绝不重查实时源",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if workflowID == "" || nodeID == "" {
				return fmt.Errorf("请使用 --workflow 与 --node")
			}
			res, err := preview.FromArtifact(cmd.Context(), workspace, workflowID, args[0], nodeID, port, limit)
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(res)
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&workflowID, "workflow", "", "稳定 workflow_id")
	cmd.Flags().StringVar(&nodeID, "node", "", "节点 ID")
	cmd.Flags().StringVar(&port, "port", "out", "端口")
	cmd.Flags().IntVar(&limit, "limit", 100, "最多返回行数")
	_ = stderr
	return cmd
}

func newRunsPinCommand(pin bool, stdout io.Writer) *cobra.Command {
	use, short := "unpin", "取消锁定运行产物"
	if pin {
		use, short = "pin", "锁定运行产物，清理时额外保留"
	}
	var workspace, workflowID string
	cmd := &cobra.Command{
		Use:   use + " <run-id>",
		Short: short,
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if workflowID == "" {
				return fmt.Errorf("请使用 --workflow 指定稳定的 workflow_id")
			}
			dir := artifact.RunDir(workspace, workflowID, args[0])
			if err := artifact.SetPinned(dir, pin); err != nil {
				return err
			}
			if pin {
				fmt.Fprintf(stdout, "已锁定运行 %s\n", args[0])
			} else {
				fmt.Fprintf(stdout, "已取消锁定运行 %s\n", args[0])
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&workflowID, "workflow", "", "稳定 workflow_id")
	return cmd
}
