package schemacatalog

import (
	"context"
	"errors"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestNumericResolutionAndVersionRefresh(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"n":9007199254740993}`, `{"n":null}`)
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	g := refresh(t, s)
	f := field(t, g, `$["n"]`)
	ref, err := g.Resolve(f.ID)
	if err != nil || ref.Type != "integer" {
		t.Fatal(ref, err)
	}
	legacy := g.Profile
	legacy.Version = jsonprofile.LegacyVersion
	for i := range legacy.Fields {
		legacy.Fields[i].NumberKinds = nil
	}
	if _, err = repo.Replace(context.Background(), g.Revision, legacy); err != nil {
		t.Fatal(err)
	}
	if old, _ := repo.Load(context.Background(), testCollection); old.Require(old.Profile.Source) == nil {
		t.Fatal("legacy schema authorized numeric query")
	}
	g = refresh(t, s)
	if g.Profile.Version != jsonprofile.Version || src.walks != 2 {
		t.Fatal("same-cut legacy catalog not rebuilt", g, src.walks)
	}
	for _, raw := range []string{`{"n":1.0}`, `{"n":1e0}`, `{"n":9223372036854775808}`, `{"n":"1"}`} {
		src.change(`{"n":2}`, raw)
		g = refresh(t, s)
		if _, err = g.Resolve(f.ID); !errors.Is(err, ErrField) {
			t.Fatal("unsafe numeric coercion", raw, err)
		}
	}
	src.change(`{"n":2}`)
	g = refresh(t, s)
	if ref, err = g.Resolve(f.ID); err != nil || ref.Type != "integer" {
		t.Fatal("replaced conflicts did not retire", ref, err)
	}
}

func TestCardinalityVersionRefresh(t *testing.T) {
	src := &fakeSource{}
	src.change(`{"id":"a"}`, `{"id":"a"}`, `{"id":null}`)
	repo := &memoryRepo{}
	s := service(t, src, repo, jsonprofile.DefaultLimits())
	g := refresh(t, s)
	legacy := g.Profile
	legacy.Version = jsonprofile.NumericVersion
	for i := range legacy.Fields {
		legacy.Fields[i].Cardinality = jsonprofile.Cardinality{}
	}
	if _, err := repo.Replace(context.Background(), g.Revision, legacy); err != nil {
		t.Fatal(err)
	}
	old, _ := repo.Load(context.Background(), testCollection)
	if old.Require(old.Profile.Source) == nil {
		t.Fatal("v2 catalog authorized query without new evidence")
	}
	if _, err := old.FieldPage(old.Revision, "", 10); !errors.Is(err, ErrNotReady) {
		t.Fatal("legacy page exposed default-valued new statistics", err)
	}
	g = refresh(t, s)
	f := field(t, g, `$["id"]`)
	if g.Profile.Version != jsonprofile.Version || src.walks != 2 || f.Cardinality.EligibleOccurrences != 2 || f.Cardinality.InspectedOccurrences != 2 || f.Cardinality.Sampled || f.DistinctEstimate != 1 {
		t.Fatal("same-cut cardinality upgrade", g, src.walks)
	}
}
