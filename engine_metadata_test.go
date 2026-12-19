package northbound_test

import (
	"testing"

	nb "github.com/PaienNate/neuronb-go"
)

func TestSourcePluginAndTagMetaRegistration(t *testing.T) {
	engine, err := nb.New(nb.WithPlugins())
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	h := engine.EmbedSource("dev-1", "g1")
	h.SetPlugin("Modbus TCP").SetGroupInterval("g1", 500).SetTagMeta("g1",
		nb.TagMeta{Name: "current", Type: nb.TagTypeFloat, Address: "1!400001"},
		nb.TagMeta{Name: "voltage", Type: nb.TagTypeUint16, Attribute: int(nb.TagAttrRead)},
	)

	srcs := engine.ListSources()
	if len(srcs) != 1 || srcs[0].Plugin != "Modbus TCP" {
		t.Fatalf("expected Plugin metadata in ListSources, got %+v", srcs)
	}
	if ms, ok := engine.GetGroupInterval("dev-1", "g1"); !ok || ms != 500 {
		t.Fatalf("expected group interval 500, got %d ok=%v", ms, ok)
	}
	tags := engine.ListTagMeta("dev-1", "g1")
	if len(tags) != 2 || tags[0].Name != "current" || tags[1].Name != "voltage" {
		t.Fatalf("unexpected tag metadata: %+v", tags)
	}
	if tags[0].Attribute != int(nb.TagAttrRead|nb.TagAttrSubscribe) || tags[0].ResolvedType != nb.TagTypeFloat {
		t.Fatalf("expected default attribute/resolved_type normalization, got %+v", tags[0])
	}
	if tags[1].Attribute != int(nb.TagAttrRead) || tags[1].ResolvedType != nb.TagTypeUint16 {
		t.Fatalf("unexpected explicit metadata preservation: %+v", tags[1])
	}

	// Fallback inference from latest published frame.
	engine.EmbedSource("dev-2", "g2")
	engine.PublishValues("dev-2", "g2", map[string]any{"temperature": 26.5, "running": true, "name": "a"})
	inferred := engine.ListTagMeta("dev-2", "g2")
	if len(inferred) != 3 {
		t.Fatalf("expected 3 inferred tags, got %+v", inferred)
	}
	byName := map[string]nb.TagMeta{}
	for _, tm := range inferred {
		byName[tm.Name] = tm
	}
	if byName["temperature"].ResolvedType != nb.TagTypeDouble || byName["running"].ResolvedType != nb.TagTypeBool || byName["name"].ResolvedType != nb.TagTypeString {
		t.Fatalf("unexpected inferred types: %+v", byName)
	}

	// Clear metadata works and UnregisterSource removes plugin metadata.
	engine.ClearTagMeta("dev-1", "g1", "current")
	if got := engine.ListTagMeta("dev-1", "g1"); len(got) != 1 || got[0].Name != "voltage" {
		t.Fatalf("expected current removed, got %+v", got)
	}
	engine.UnregisterSource("dev-1")
	if p := engine.GetSourcePlugin("dev-1"); p != "" {
		t.Fatalf("expected plugin metadata cleared on unregister, got %q", p)
	}
}
