package cli

import (
	"encoding/json"
	"fmt"
	"io"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/executor"
	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func newCompileCommand(reg *node.Registry, stdout, stderr io.Writer) *cobra.Command {
	var allowed []string
	cmd := &cobra.Command{
		Use:   "compile <workflow.json>",
		Short: "编译执行计划，不执行 Sink，也不打开外部业务目标",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			doc, err := workflow.LoadFile(args[0])
			if err != nil {
				return err
			}
			plan, _, err := executor.Compile(doc, executor.Options{
				Registry:    reg,
				WorkflowDir: doc.SourceDir,
				AllowedDirs: allowed,
			})
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(plan); err != nil {
				return err
			}
			if len(plan.Issues) > 0 {
				fmt.Fprintf(stderr, "计划已生成，但有 %d 个节点尚未实现执行，不能当作运行成功。\n", len(plan.Issues))
				return fmt.Errorf("编译计划包含尚未实现执行的节点")
			}
			return nil
		},
	}
	cmd.Flags().StringSliceVar(&allowed, "allowed-dir", nil, "额外允许的数据路径根目录")
	return cmd
}
