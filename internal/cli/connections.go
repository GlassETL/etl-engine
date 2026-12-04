package cli

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/connection"
	"github.com/GlassETL/etl-engine/internal/nodes"
)

func newConnectionsCommand(stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{Use: "connections", Short: "测试数据连接"}
	cmd.AddCommand(newConnectionsTestCommand(stdout, stderr))
	return cmd
}

func newConnectionsTestCommand(stdout, stderr io.Writer) *cobra.Command {
	var connectionsPath string
	var timeout time.Duration
	cmd := &cobra.Command{
		Use:   "test <connection-id>",
		Short: "测试连接（带超时）。凭据只从环境变量读取，不会打印密码",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if connectionsPath == "" {
				return fmt.Errorf("请使用 --connections 指定连接配置文件")
			}
			file, err := connection.LoadFile(connectionsPath)
			if err != nil {
				return err
			}
			all, err := file.Resolve()
			if err != nil {
				return err
			}
			id := args[0]
			cfg, err := connection.Lookup(all, id, "")
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
			defer cancel()
			switch cfg.Config.Type {
			case "clickhouse":
				err = nodes.PingClickHouse(ctx, cfg)
			case "mysql":
				err = nodes.PingMySQL(ctx, cfg)
			case "mongodb":
				err = nodes.PingMongo(ctx, cfg)
			case "feishu":
				err = nodes.PingFeishu(ctx, cfg)
			case "s3", "rustfs":
				err = nodes.PingS3(ctx, cfg)
			default:
				return fmt.Errorf("连接类型 %s 的测试尚未实现", cfg.Config.Type)
			}
			if err != nil {
				return err
			}
			fmt.Fprintf(stdout, "连接 %s（%s）测试成功。\n", id, cfg.Redacted())
			return nil
		},
	}
	cmd.Flags().StringVar(&connectionsPath, "connections", "", "连接配置文件")
	cmd.Flags().DurationVar(&timeout, "timeout", 5*time.Second, "连接超时")
	_ = stderr
	return cmd
}
