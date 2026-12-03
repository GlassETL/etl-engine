package cli

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/node"
)

func newResumeCommand(reg *node.Registry, stdout, stderr io.Writer) *cobra.Command {
	var workspace, connectionsPath, from, workflowFile string
	var allowSQL, replaySinks bool
	cmd := &cobra.Command{
		Use:   "resume <parent-run-id> --from <node-id> --workflow-file <file>",
		Short: "从父运行的检查点恢复，生成新的 Run ID",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if from == "" || workflowFile == "" {
				return fmt.Errorf("请提供 --from 与 --workflow-file")
			}
			// Reuse run flags by constructing equivalent arguments through the run command.
			run := newRunCommand(reg, stdout, stderr)
			rargs := []string{workflowFile, "--workspace", workspace, "--parent-run", args[0], "--from", from}
			if connectionsPath != "" {
				rargs = append(rargs, "--connections", connectionsPath)
			}
			if allowSQL {
				rargs = append(rargs, "--allow-sql")
			}
			if replaySinks {
				rargs = append(rargs, "--replay-sinks")
			}
			run.SetArgs(rargs)
			return run.Execute()
		},
	}
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录")
	cmd.Flags().StringVar(&connectionsPath, "connections", "", "连接配置文件")
	cmd.Flags().StringVar(&from, "from", "", "从此节点开始重新计算（上游使用父运行检查点）")
	cmd.Flags().StringVar(&workflowFile, "workflow-file", "", "当前工作流文件")
	cmd.Flags().BoolVar(&allowSQL, "allow-sql", false, "允许自定义 SQL")
	cmd.Flags().BoolVar(&replaySinks, "replay-sinks", false, "允许重放外部 Sink")
	return cmd
}
