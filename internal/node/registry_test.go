package node_test

import (
	"testing"

	"github.com/GlassETL/etl-engine/internal/node"
)

func validDef(typ string, ver int) node.Definition {
	return node.Definition{
		Type:         typ,
		Version:      ver,
		Category:     node.CategorySource,
		Title:        typ,
		TitleZH:      typ,
		ConfigSchema: []byte(`{"type":"object"}`),
	}
}

func TestRegisterAndLookup(t *testing.T) {
	reg := node.NewRegistry()
	if err := reg.Register(validDef("source.csv", 1)); err != nil {
		t.Fatal(err)
	}
	def, err := reg.Lookup("source.csv", 1)
	if err != nil {
		t.Fatal(err)
	}
	if def.Type != "source.csv" || def.Version != 1 {
		t.Fatalf("unexpected definition: %+v", def)
	}
}

func TestRejectDuplicateAndMissing(t *testing.T) {
	reg := node.NewRegistry()
	if err := reg.Register(validDef("source.csv", 1)); err != nil {
		t.Fatal(err)
	}
	if err := reg.Register(validDef("source.csv", 1)); err == nil {
		t.Fatal("expected duplicate registration to fail")
	}
	if _, err := reg.Lookup("source.csv", 2); err == nil {
		t.Fatal("expected missing version to fail")
	}
	if err := reg.Register(validDef("", 1)); err == nil {
		t.Fatal("expected empty type to fail")
	}
	if err := reg.Register(validDef("source.csv", 0)); err == nil {
		t.Fatal("expected version 0 to fail")
	}
}

func TestListSorted(t *testing.T) {
	reg := node.NewRegistry()
	for _, def := range []node.Definition{
		validDef("transform.filter", 1),
		validDef("source.csv", 2),
		validDef("source.csv", 1),
	} {
		if err := reg.Register(def); err != nil {
			t.Fatal(err)
		}
	}
	list := reg.List()
	if len(list) != 3 {
		t.Fatalf("len=%d", len(list))
	}
	if list[0].Type != "source.csv" || list[0].Version != 1 {
		t.Fatalf("first=%+v", list[0])
	}
	if list[1].Type != "source.csv" || list[1].Version != 2 {
		t.Fatalf("second=%+v", list[1])
	}
	if list[2].Type != "transform.filter" {
		t.Fatalf("third=%+v", list[2])
	}
}
