package cli

import (
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/execution"
	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func newRunCommand(reg *node.Registry, stdout, stderr io.Writer) *cobra.Command {
	var allowed []string
	var workspace, connectionsPath string
	cmd := &cobra.Command{
		Use:   "run <workflow.json>",
		Short: "按 debug 模式逐节点真实执行工作流",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			doc, err := workflow.LoadFile(args[0])
			if err != nil {
				return err
			}
			var conns map[string]connection.Resolved
			if connectionsPath != "" {
				file, err := connection.LoadFile(connectionsPath)
				if err != nil {
					return err
				}
				conns, err = file.Resolve()
				if err != nil {
					return err
				}
			}
			res, err := executor.Run(cmd.Context(), doc, executor.Options{
				Registry:    reg,
				Workspace:   workspace,
				WorkflowDir: doc.SourceDir,
				AllowedDirs: allowed,
				Connections: conns,
			})
			if res != nil && res.Report != nil {
				printRun(stdout, res.Report)
			}
			if err != nil {
				if res != nil && res.Report != nil && res.Report.Error != nil {
					fmt.Fprintf(stderr, "运行失败：[%s] %s\n", res.Report.Error.Code, res.Report.Error.Message)
				}
				return err
			}
			if res.Report.Status != execution.StatusSucceeded {
				return fmt.Errorf("运行以状态 %s 结束", res.Report.Status)
			}
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&allowed, "allowed-dir", nil, "额外允许的数据路径根目录")
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "运行工作目录（产物与事件写入其中）")
	cmd.Flags().StringVar(&connectionsPath, "connections", "", "连接配置文件（凭据只从环境变量读取）")
	return cmd
}

func printRun(w io.Writer, rep *execution.Report) {
	fmt.Fprintf(w, "运行 %s 状态：%s\n", rep.RunID, rep.Status)
	fmt.Fprintf(w, "  工作流：%s\n", rep.WorkflowID)
	fmt.Fprintf(w, "  模式：%s\n", rep.Mode)
	fmt.Fprintf(w, "  事件：%s\n", rep.EventPath)
	fmt.Fprintf(w, "  报告：%s\n", rep.ReportPath)
	for id, st := range rep.Nodes {
		line := fmt.Sprintf("  节点 %s（%s）：%s", id, st.Type, st.Status)
		if st.RowCount != nil {
			line += fmt.Sprintf("，行数 %d", *st.RowCount)
		}
		if st.Error != nil {
			line += "，" + st.Error.Message
		}
		fmt.Fprintln(w, line)
	}
}
