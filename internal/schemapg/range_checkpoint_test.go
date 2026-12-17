package schemapg

import (
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestRangeCheckpointFallbackAndScope(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "collection"}, Slice: schemacatalog.RangeUnitSlice, Snapshot: "union:1"}
	makeCheckpoint := func(source jsonprofile.Source) *jsonprofile.Checkpoint {
		t.Helper()
		p, err := jsonprofile.NewRange(source, jsonprofile.DefaultLimits(), jsonprofile.FieldRange{})
		if err != nil {
			t.Fatal(err)
		}
		if err = p.Observe([]byte(`{"id":"record"}`)); err != nil {
			t.Fatal(err)
		}
		e, err := p.Evidence("")
		if err != nil {
			t.Fatal(err)
		}
		c, err := e.Checkpoint()
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	c := makeCheckpoint(source)
	b := schemacatalog.RangeBuild{Source: source, Limits: jsonprofile.DefaultLimits(), Units: 1}
	w := schemacatalog.RangeWork{Unit: 1, Evidence: c.Bytes(), Checkpoint: c}
	if _, err := rangeAggregate(b, w); err != nil {
		t.Fatal(err)
	}
	if _, err := rangeEvidence([]byte(`{"invalid":true}`), c); err == nil {
		t.Fatal("changed bytes trusted")
	}
	other := source
	other.TenantID = "another-tenant"
	w.Evidence = makeCheckpoint(other).Bytes()
	e, err := rangeEvidence(w.Evidence, c)
	if err != nil || e.Header().Source != other {
		t.Fatal("mismatched handle did not decode actual bytes", err)
	}
	if _, err = rangeAggregate(b, w); err == nil {
		t.Fatal("cross-tenant evidence accepted")
	}
	w.Evidence = c.Bytes()
	w.Checkpoint = nil
	if _, err = rangeAggregate(b, w); err != nil {
		t.Fatal("persisted bytes must remain supported", err)
	}
	w.Range.After = `$["id"]`
	if _, err = rangeAggregate(b, w); err == nil {
		t.Fatal("changed range accepted")
	}
}
