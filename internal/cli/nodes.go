package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/node"
)

func newNodesCommand(reg *node.Registry, stdout io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "nodes",
		Short: "列出或查看已注册节点",
	}
	cmd.AddCommand(newNodesListCommand(reg, stdout))
	cmd.AddCommand(newNodesDescribeCommand(reg, stdout))
	return cmd
}

func newNodesListCommand(reg *node.Registry, stdout io.Writer) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "list",
		Short: "列出已注册的节点类型与版本",
		RunE: func(cmd *cobra.Command, args []string) error {
			list := reg.List()
			if asJSON {
				enc := json.NewEncoder(stdout)
				enc.SetIndent("", "  ")
				return enc.Encode(list)
			}
			tw := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
			fmt.Fprintln(tw, "类型\t版本\t分类\t中文名称\t分组")
			for _, def := range list {
				fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%s\n", def.Type, def.Version, def.Category, def.TitleZH, def.UIHints.PaletteGroupZH)
			}
			return tw.Flush()
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出完整定义")
	return cmd
}

func newNodesDescribeCommand(reg *node.Registry, stdout io.Writer) *cobra.Command {
	var version int
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "describe <type>",
		Short: "查看节点定义、端口、配置 Schema 与界面提示",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			typ := args[0]
			var defs []node.Definition
			if version > 0 {
				def, err := reg.Lookup(typ, version)
				if err != nil {
					return err
				}
				defs = []node.Definition{*def}
			} else {
				vers := reg.Versions(typ)
				if len(vers) == 0 {
					return fmt.Errorf("未注册的节点类型 %s。使用 etl nodes list 查看可用节点", typ)
				}
				for _, v := range vers {
					def, err := reg.Lookup(typ, v)
					if err != nil {
						return err
					}
					defs = append(defs, *def)
				}
			}
			if asJSON {
				enc := json.NewEncoder(stdout)
				enc.SetIndent("", "  ")
				if len(defs) == 1 {
					return enc.Encode(defs[0])
				}
				return enc.Encode(defs)
			}
			for i, def := range defs {
				if i > 0 {
					fmt.Fprintln(stdout)
				}
				printDefinition(stdout, def)
			}
			return nil
		},
	}
	cmd.Flags().IntVar(&version, "version", 0, "指定节点版本，默认输出该类型的全部已注册版本")
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}

func printDefinition(w io.Writer, def node.Definition) {
	fmt.Fprintf(w, "类型：%s\n", def.Type)
	fmt.Fprintf(w, "版本：%d\n", def.Version)
	fmt.Fprintf(w, "分类：%s（%s）\n", def.UIHints.PaletteGroupZH, def.Category)
	fmt.Fprintf(w, "名称：%s / %s\n", def.TitleZH, def.Title)
	if def.DescriptionZH != "" {
		fmt.Fprintf(w, "说明：%s\n", def.DescriptionZH)
	}
	fmt.Fprintln(w, "输入端口：")
	if len(def.Inputs) == 0 {
		fmt.Fprintln(w, "  （无）")
	}
	for _, p := range def.Inputs {
		req := "可选"
		if p.Required {
			req = "必填"
		}
		mult := "单连接"
		if p.Multiple {
			mult = "可多连接"
		}
		fmt.Fprintf(w, "  - %s（%s，%s，%s）\n", p.Name, p.TitleZH, req, mult)
	}
	fmt.Fprintln(w, "输出端口：")
	if len(def.Outputs) == 0 {
		fmt.Fprintln(w, "  （无）")
	}
	for _, p := range def.Outputs {
		fmt.Fprintf(w, "  - %s（%s）\n", p.Name, p.TitleZH)
	}
	if def.UIHints.CustomEditor != "" {
		fmt.Fprintf(w, "可视化编辑器：%s\n", def.UIHints.CustomEditor)
	}
	if len(def.UIHints.Controls) > 0 {
		fmt.Fprintln(w, "配置项（供表单使用）：")
		for name, c := range def.UIHints.Controls {
			adv := ""
			if c.Advanced {
				adv = "，高级选项"
			}
			fmt.Fprintf(w, "  - %s：%s（控件 %s%s）\n", name, c.LabelZH, c.Widget, adv)
			if c.HelpZH != "" {
				fmt.Fprintf(w, "    %s\n", c.HelpZH)
			}
			if c.Example != "" {
				fmt.Fprintf(w, "    示例：%s\n", c.Example)
			}
		}
	}
	fmt.Fprintln(w, "配置 Schema：")
	fmt.Fprintln(w, string(def.ConfigSchema))
}
