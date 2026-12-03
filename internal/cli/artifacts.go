package cli

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/retention"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func newArtifactsCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{Use: "artifacts", Short: "管理计算产物"}
	cmd.AddCommand(newArtifactsPruneCommand(stdout, stderr))
	return cmd
}

func newArtifactsPruneCommand(stdout, stderr io.Writer) *cobra.Command {
	var workspace, workflowID, workflowFile string
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "prune",
		Short: "按 N/M/K 策略清理未保护的计算产物；运行记录始终保留",
		RunE: func(cmd *cobra.Command, args []string) error {
			if workflowID == "" && workflowFile == "" {
				return fmt.Errorf("请使用 --workflow 或 --workflow-file")
			}
			var ret workflow.Retention
			if workflowFile != "" {
				doc, err := workflow.LoadFile(workflowFile)
				if err != nil {
					return err
				}
				if workflowID == "" {
					workflowID = doc.Workflow.WorkflowID
				}
				ret = doc.Workflow.Retention
			}
			plan, err := retention.BuildPlan(retention.Options{Workspace: workspace, WorkflowID: workflowID, Retention: ret})
			if err != nil {
				return err
			}
			if dryRun {
				enc := json.NewEncoder(stdout)
				enc.SetIndent("", "  ")
				return enc.Encode(plan)
			}
			n, err := retention.Apply(plan)
			if err != nil {
				return err
			}
			fmt.Fprintf(stdout, "已清理 %d 次运行的计算产物（运行记录仍保留）。\n", n)
			return nil
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&workflowID, "workflow", "", "稳定 workflow_id")
	cmd.Flags().StringVar(&workflowFile, "workflow-file", "", "读取工作流中的 retention 配置")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只打印清理计划，不删除文件")
	_ = stderr
	return cmd
}
