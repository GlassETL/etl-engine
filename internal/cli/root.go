package cli

import (
	"io"
	"os"

	"github.com/spf13/cobra"

	"github.com/GlassETL/etl-engine/internal/builtin"
	"github.com/GlassETL/etl-engine/internal/node"
)

// Version is the CLI version string for this milestone.
const Version = "0.2.0-m6"

// Options configures CLI IO and the node registry.
type Options struct {
	Registry *node.Registry
	Stdout   io.Writer
	Stderr   io.Writer
}

// NewRoot builds the etl command tree.
func NewRoot(opts Options) (*cobra.Command, error) {
	reg := opts.Registry
	if reg == nil {
		var err error
		reg, err = builtin.NewRegistry()
		if err != nil {
			return nil, err
		}
	}
	stdout := opts.Stdout
	if stdout == nil {
		stdout = os.Stdout
	}
	stderr := opts.Stderr
	if stderr == nil {
		stderr = os.Stderr
	}

	root := &cobra.Command{
		Use:           "etl",
		Short:         "GlassETL 独立 CLI 执行内核",
		Long:          "GlassETL etl-engine：由 JSON 工作流驱动的独立执行内核。当前里程碑为 M1（工作流校验与节点目录）。",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(stdout)
	root.SetErr(stderr)
	root.AddCommand(newVersionCommand(stdout))
	root.AddCommand(newNodesCommand(reg, stdout))
	root.AddCommand(newValidateCommand(reg, stdout, stderr))
	root.AddCommand(newCompileCommand(reg, stdout, stderr))
	root.AddCommand(newRunCommand(reg, stdout, stderr))
	root.AddCommand(newRunsCommand(stdout, stderr))
	root.AddCommand(newPreviewCommand(reg, stdout, stderr))
	root.AddCommand(newArtifactsCommand(stdout, stderr))
	root.AddCommand(newConnectionsCommand(stdout, stderr))
	root.AddCommand(newResumeCommand(reg, stdout, stderr))
	return root, nil
}

// Execute runs the root command with process arguments.
func Execute() error {
	root, err := NewRoot(Options{})
	if err != nil {
		return err
	}
	return root.Execute()
}
