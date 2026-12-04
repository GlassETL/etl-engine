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
	for _, typ := range []string{"source.csv", "transform.join", "sink.parquet", "source.mysql", "source.mongodb", "source.feishu_bitable", "transform.allocation", "source.s3", "sink.s3"} {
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
	_, _, err = run(t, "nodes", "describe", "source.does_not_exist")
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

func TestCompileAndRunOfficialWorkflow(t *testing.T) {
	example := filepath.Join("..", "..", "examples", "sku_sales.json")
	out, errOut, err := run(t, "compile", example)
	if err != nil {
		t.Fatalf("compile: %v stderr=%s stdout=%s", err, errOut, out)
	}
	if !strings.Contains(out, "sku_sales") || !strings.Contains(out, `"executable": true`) {
		t.Fatalf("compile output: %s", out)
	}
	ws := t.TempDir()
	out, errOut, err = run(t, "run", example, "--workspace", ws)
	if err != nil {
		t.Fatalf("run: %v stderr=%s stdout=%s", err, errOut, out)
	}
	if !strings.Contains(out, "succeeded") {
		t.Fatalf("run output: %s", out)
	}
}
