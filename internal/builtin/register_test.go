package builtin_test

import (
	"testing"

	"github.com/GlassETL/etl-engine/internal/builtin"
)

func TestRegisterAllDefinitions(t *testing.T) {
	reg, err := builtin.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	list := reg.List()
	want := []string{
		"source.csv", "source.parquet", "source.json", "source.excel", "source.mysql", "source.mongodb",
		"source.feishu_bitable", "source.feishu_sheet", "source.s3",
		"transform.select", "transform.filter", "transform.expression", "transform.join", "transform.aggregate",
		"transform.rename", "transform.cast", "transform.union", "transform.distinct", "transform.sort", "transform.limit",
		"transform.sql", "transform.allocation",
		"sink.clickhouse", "sink.console", "sink.parquet", "sink.csv", "sink.s3",
	}
	if len(list) != len(want) {
		t.Fatalf("got %d definitions, want %d", len(list), len(want))
	}
	for _, typ := range want {
		if _, err := reg.Lookup(typ, 1); err != nil {
			t.Errorf("missing %s: %v", typ, err)
		}
	}
	for _, def := range list {
		if def.TitleZH == "" || def.UIHints.PaletteGroupZH == "" {
			t.Errorf("%s missing Chinese palette metadata", def.Type)
		}
		if len(def.ConfigSchema) == 0 {
			t.Errorf("%s missing schema", def.Type)
		}
	}
	if err := builtin.Register(reg); err == nil {
		t.Fatal("expected duplicate register to fail")
	}
}
