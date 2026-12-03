package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/execution"
)

func newRunsCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "runs",
		Short: "查看已结束运行的报告与事件",
	}
	cmd.AddCommand(newRunsInspectCommand(stdout, stderr))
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
