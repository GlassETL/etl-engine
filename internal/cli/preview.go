package cli

import (
	"encoding/json"
	"io"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/node"
	"github.com/GlassETL/etl-engine/internal/preview"
	"github.com/GlassETL/etl-engine/internal/workflow"
)

func newPreviewCommand(reg *node.Registry, stdout, stderr io.Writer) *cobra.Command {
	var nodeID, port string
	var limit int
	var allowed []string
	var workspace string
	cmd := &cobra.Command{
		Use:   "preview <workflow.json>",
		Short: "预览指定节点输出；只执行必要上游，不执行 Sink 副作用",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if nodeID == "" {
				return cmd.Usage()
			}
			doc, err := workflow.LoadFile(args[0])
			if err != nil {
				return err
			}
			res, err := preview.FromWorkflow(cmd.Context(), doc, reg, workspace, nodeID, port, limit, allowed)
			if err != nil {
				return err
			}
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(res)
		},
	}
	cmd.Flags().StringVar(&nodeID, "node", "", "目标节点 ID")
	cmd.Flags().StringVar(&port, "port", "out", "输出端口")
	cmd.Flags().IntVar(&limit, "limit", 100, "最多返回行数（上限 1000）")
	cmd.Flags().StringSliceVar(&allowed, "allowed-dir", nil, "额外允许的数据路径根目录")
	cmd.Flags().StringVar(&workspace, "workspace", "workspace", "预览任务工作目录")
	_ = cmd.MarkFlagRequired("node")
	_ = stderr
	return cmd
}
