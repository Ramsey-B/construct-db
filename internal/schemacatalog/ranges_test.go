package schemacatalog

import (
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestCompleteEmptyRangeUnit(t *testing.T) {
	source := jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Slice: RangeUnitSlice, Snapshot: "version"}
	limits := jsonprofile.DefaultLimits()
	makeState := func(r jsonprofile.FieldRange, raw string) RangeUnit {
		t.Helper()
		p, err := jsonprofile.NewRange(source, limits, r)
		if err != nil {
			t.Fatal(err)
		}
		if raw != "" {
			if err = p.Observe([]byte(raw)); err != nil {
				t.Fatal(err)
			}
		}
		e, err := p.Evidence("")
		if err != nil {
			t.Fatal(err)
		}
		wire, err := e.EncodePrivate()
		if err != nil {
			t.Fatal(err)
		}
		return RangeUnit{Source: source, Range: r, Evidence: wire, Done: true}
	}
	empty := makeState(jsonprofile.FieldRange{}, "")
	if ok, err := completeEmptyRangeUnit(empty, source, limits); err != nil || !ok {
		t.Fatal("exact empty proof", ok, err)
	}
	for name, state := range map[string]RangeUnit{
		"missing":      {},
		"nonempty":     makeState(jsonprofile.FieldRange{}, `{"a":1}`),
		"null record":  makeState(jsonprofile.FieldRange{}, `null`),
		"empty object": makeState(jsonprofile.FieldRange{}, `{}`),
		"unselected fields are not empty records": makeState(jsonprofile.FieldRange{After: `$["z"]`}, `{"a":1}`),
		"partial field interval":                  makeState(jsonprofile.FieldRange{After: "$"}, ""),
	} {
		t.Run(name, func(t *testing.T) {
			if ok, err := completeEmptyRangeUnit(state, source, limits); err != nil || ok {
				t.Fatal(ok, err)
			}
		})
	}
	changed := source
	changed.Snapshot = "new deletes"
	if ok, err := completeEmptyRangeUnit(empty, changed, limits); err != nil || ok {
		t.Fatal("source invalidation", ok, err)
	}
	changed.Collection.TenantID = "another"
	if ok, err := completeEmptyRangeUnit(empty, changed, limits); err != nil || ok {
		t.Fatal("scope isolation", ok, err)
	}
	changedLimits := limits
	changedLimits.Fields++
	if ok, err := completeEmptyRangeUnit(empty, source, changedLimits); err != nil || ok {
		t.Fatal("limits invalidation", ok, err)
	}
	unfinished := empty
	unfinished.Done = false
	if ok, err := completeEmptyRangeUnit(unfinished, source, limits); err != nil || ok {
		t.Fatal("unfinished evidence", ok, err)
	}
	corrupt := empty
	corrupt.Evidence = []byte(`{}`)
	if ok, err := completeEmptyRangeUnit(corrupt, source, limits); err != ErrNotReady || ok {
		t.Fatal("corrupt evidence", ok, err)
	}
}

func TestRangeUnitPagingV1EvidenceIsNotReusable(t *testing.T) {
	limits := jsonprofile.DefaultLimits()
	legacy := jsonprofile.Source{
		Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"},
		Slice:      "field-range-units-v1:" + jsonprofile.EvidenceVersion,
		Snapshot:   "immutable-unit",
	}
	p, err := jsonprofile.NewRange(legacy, limits, jsonprofile.FieldRange{})
	if err != nil {
		t.Fatal(err)
	}
	e, err := p.Evidence("")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := e.EncodePrivate()
	if err != nil {
		t.Fatal(err)
	}
	current := legacy
	current.Slice = RangeUnitSlice
	ok, err := completeEmptyRangeUnit(RangeUnit{Source: legacy, Evidence: wire, Done: true}, current, limits)
	if err != nil || ok {
		t.Fatal("legacy paging evidence became current authority", ok, err)
	}
}
