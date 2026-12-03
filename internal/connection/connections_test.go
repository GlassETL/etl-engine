package connection

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFileRejectsEmbeddedPassword(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(p, []byte(`{"connections":{"w":{"type":"clickhouse","host":"127.0.0.1","port":9000,"password":"secret"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(p); err == nil {
		t.Fatal("应拒绝明文密码")
	}
}

func TestResolvePasswordEnv(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "ok.json")
	if err := os.WriteFile(p, []byte(`{"connections":{"warehouse":{"type":"clickhouse","host":"127.0.0.1","port":9000,"database":"etl_m4","username":"default","password_env":"ETL_TEST_CH_PASSWORD"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ETL_TEST_CH_PASSWORD", "from-env")
	file, err := LoadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	all, err := file.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	got := all["warehouse"]
	if got.Password != "from-env" {
		t.Fatalf("password not resolved from env")
	}
	if red := got.Redacted(); contains(red, "from-env") {
		t.Fatalf("redacted leaked password: %s", red)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}
