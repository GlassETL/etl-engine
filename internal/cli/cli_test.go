package cli_test

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GlassETL/etl-engine/internal/cli"
)

func run(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	stdout := &bytes.Buffer{}
	stderr := &bytes.Buffer{}
	root, err := cli.NewRoot(cli.Options{Stdout: stdout, Stderr: stderr})
	if err != nil {
		t.Fatal(err)
	}
	root.SetArgs(args)
	execErr := root.Execute()
	return stdout.String(), stderr.String(), execErr
}

func TestVersionAndNodes(t *testing.T) {
	out, _, err := run(t, "version")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, cli.Version) {
		t.Fatalf("version output: %s", out)
	}
	out, _, err = run(t, "nodes", "list")
	if err != nil {
		t.Fatal(err)
	}
	for _, typ := range []string{"source.csv", "transform.join", "sink.parquet"} {
		if !strings.Contains(out, typ) {
			t.Fatalf("list missing %s:\n%s", typ, out)
		}
	}
	if !strings.Contains(out, "左右合并") {
		t.Fatalf("expected Chinese title in list:\n%s", out)
	}
	out, _, err = run(t, "nodes", "describe", "transform.join")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "left") || !strings.Contains(out, "right") || !strings.Contains(out, "join-keys") {
		t.Fatalf("describe join:\n%s", out)
	}
	_, _, err = run(t, "nodes", "describe", "source.mysql")
	if err == nil {
		t.Fatal("expected unknown type")
	}
}

func TestValidateExampleAndErrors(t *testing.T) {
	example := filepath.Join("..", "..", "examples", "sku_sales.json")
	out, _, err := run(t, "validate", example)
	if err != nil {
		t.Fatalf("validate example: %v", err)
	}
	if !strings.Contains(out, "sku_sales") || !strings.Contains(out, "校验通过") {
		t.Fatalf("output: %s", out)
	}

	dir := t.TempDir()
	bad := filepath.Join(dir, "bad.json")
	data, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	text := strings.Replace(string(data), `"mode": "debug"`, `"mode": "turbo"`, 1)
	if err := os.WriteFile(bad, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	_, errOut, err := run(t, "validate", bad)
	if err == nil {
		t.Fatal("expected invalid mode to fail")
	}
	if !strings.Contains(errOut, "INVALID_EXECUTION_MODE") {
		t.Fatalf("stderr: %s", errOut)
	}
}

func TestCompileOfficialWorkflow(t *testing.T) {
	example := filepath.Join("..", "..", "examples", "sku_sales.json")
	out, errOut, err := run(t, "compile", example)
	if err == nil {
		t.Fatal("compile should report unimplemented official node execution")
	}
	if !strings.Contains(out, "sku_sales") {
		t.Fatalf("stdout=%s", out)
	}
	if !strings.Contains(errOut, "尚未实现执行") && !strings.Contains(err.Error(), "尚未实现执行") {
		t.Fatalf("err=%v stderr=%s", err, errOut)
	}
}

func TestRunRejectsOfficialWorkflow(t *testing.T) {
	example := filepath.Join("..", "..", "examples", "sku_sales.json")
	ws := t.TempDir()
	_, errOut, err := run(t, "run", example, "--workspace", ws)
	if err == nil {
		t.Fatal("run must not fake success for unimplemented nodes")
	}
	if !strings.Contains(errOut, "NODE_NOT_EXECUTABLE") && !strings.Contains(err.Error(), "尚未实现") && !strings.Contains(err.Error(), "NODE_NOT_EXECUTABLE") {
		t.Fatalf("err=%v stderr=%s", err, errOut)
	}
}
