package cli

import (
	"fmt"
	"io"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func newValidateCommand(reg *node.Registry, stdout, stderr io.Writer) *cobra.Command {
	var allowed []string
	cmd := &cobra.Command{
		Use:   "validate <workflow.json>",
		Short: "校验工作流 JSON、DAG、节点配置与保留策略，不连接业务数据源",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			path := args[0]
			doc, err := workflow.LoadFile(path)
			if err != nil {
				return err
			}
			res, err := workflow.ValidateDocument(doc, workflow.Options{
				Registry:    reg,
				WorkflowDir: doc.SourceDir,
				AllowedDirs: allowed,
			})
			if err != nil {
				if list, ok := err.(workflow.ErrorList); ok {
					fmt.Fprintf(stderr, "工作流校验失败，共 %d 个问题：\n", len(list))
					for i, e := range list {
						fmt.Fprintf(stderr, "  %d. [%s] %s\n", i+1, e.Code, e.Message)
						if e.NodeID != "" {
							fmt.Fprintf(stderr, "      节点：%s\n", e.NodeID)
						}
						if e.Path != "" {
							fmt.Fprintf(stderr, "      位置：%s\n", e.Path)
						}
					}
					return fmt.Errorf("校验未通过")
				}
				return err
			}
			wf := res.Workflow
			rel := path
			if abs, aerr := filepath.Abs(path); aerr == nil {
				rel = abs
			}
			fmt.Fprintf(stdout, "工作流 %s 校验通过。\n", wf.WorkflowID)
			fmt.Fprintf(stdout, "  文件：%s\n", rel)
			fmt.Fprintf(stdout, "  节点：%d，边：%d\n", len(wf.Nodes), len(wf.Edges))
			fmt.Fprintf(stdout, "  执行模式：%s，物化：%s\n", wf.Execution.Mode, wf.Execution.Materialization)
			fmt.Fprintf(stdout, "  保留次数：成功 %d，失败 %d，取消 %d\n",
				*wf.Retention.Success.KeepRuns, *wf.Retention.Failure.KeepRuns, *wf.Retention.Canceled.KeepRuns)
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&allowed, "allowed-dir", nil, "额外允许的数据路径根目录（可重复）。默认包含工作流文件所在目录")
	return cmd
}
