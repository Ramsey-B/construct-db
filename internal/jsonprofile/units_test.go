package jsonprofile

import (
	"bytes"
	"reflect"
	"testing"
)

func TestMergeLeafSourcesReplacementAndBindings(t *testing.T) {
	l := DefaultLimits()
	a := evidenceLeaf(t, "a", l, `{"x":"old","retired":true}`)
	b := evidenceLeaf(t, "a", l, `{"x":"shared","items":[{"n":1}]}`)
	a.p.source.Snapshot = "unit-a"
	b.p.source.Snapshot = "unit-b"
	source := a.p.source
	source.Snapshot = "published"
	before, _ := b.EncodePrivate()
	merged, err := MergeLeafSources(source, "a", []*Evidence{a, b})
	if err != nil || merged.Summary().RecordsSeen != 2 {
		t.Fatal(err)
	}
	// Replacement reconstructs the union; stale extrema/fields cannot survive.
	replacement := evidenceLeaf(t, "a", l, `{"x":"new"}`)
	replacement.p.source.Snapshot = "unit-c"
	merged, err = MergeLeafSources(source, "a", []*Evidence{replacement, b})
	if err != nil {
		t.Fatal(err)
	}
	want := evidenceLeaf(t, "a", l, `{"x":"new"}`, `{"x":"shared","items":[{"n":1}]}`)
	want.p.source = source
	if !reflect.DeepEqual(merged.Summary(), want.Summary()) {
		t.Fatal("replacement union differs")
	}
	after, _ := b.EncodePrivate()
	if !bytes.Equal(before, after) {
		t.Fatal("input changed")
	}
	for _, units := range [][]*Evidence{nil, {nil}, {a, a}, make([]*Evidence, 17)} {
		if _, err = MergeLeafSources(source, "a", units); err == nil {
			t.Fatal("invalid union accepted")
		}
	}
	other := source
	other.TenantID = "other"
	if _, err = MergeLeafSources(other, "a", []*Evidence{a}); err == nil {
		t.Fatal("cross-tenant rebind")
	}
	if _, err = MergeLeafSources(source, "b", []*Evidence{a}); err == nil {
		t.Fatal("cross-partition rebind")
	}
}
