package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
	"net/http"
	"testing"
)

type relationshipPorts struct {
	fakePorts
	candidates []schemacatalog.RelationshipCandidate
}

func (f *relationshipPorts) Relationships(_ context.Context, c jsonprofile.Collection, _ string, in schemacatalog.RelationshipSearch) (schemacatalog.RelationshipPage, error) {
	f.calls++
	f.key.Collection = c
	return schemacatalog.RelationshipPage{Generation: in.Generation, Candidates: f.candidates}, f.fail
}

func TestRelationshipEndpointCarriesValueFreeSignals(t *testing.T) {
	v := 1.0
	f := &relationshipPorts{candidates: []schemacatalog.RelationshipCandidate{{State: "proposed", Signals: &schemacatalog.RelationshipSignals{
		Version: "relationship-signals-v1", MatchedDistinct: 1, LeftContainment: &v,
		Left: schemacatalog.RelationshipPopulation{RecordsProfiled: 100, Documents: 100, Occurrences: 100, InspectedScalars: 100, DistinctEstimate: 1},
	}}}}
	s, _ := NewWithOptions(f, f, f, func(*http.Request) (string, error) { return "authenticated", nil }, Options{Relationships: f})
	w := request(s, "POST", "/v2/collections/c/fields/f/relationships/search", `{"generation":1,"limit":1}`, nil)
	var page schemacatalog.RelationshipPage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Candidates) != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	signals := page.Candidates[0].Signals
	if signals == nil || signals.Left.RecordsProfiled != 100 || signals.Left.DistinctEstimate != 1 || signals.LeftContainment == nil || *signals.LeftContainment != 1 || signals.RightContainment != nil || page.Candidates[0].Executable {
		t.Fatal(w.Body.String())
	}
}
func TestRelationshipEndpointBoundsAndTenant(t *testing.T) {
	f := &relationshipPorts{}
	resolver := func(*http.Request) (string, error) { return "authenticated", nil }
	s, _ := NewWithOptions(f, f, f, resolver, Options{Relationships: f})
	path := "/v2/collections/c/fields/f/relationships/search"
	for _, body := range []string{`{"generation":1,"limit":0}`, `{"generation":1,"limit":33}`, `{"generation":0,"limit":1}`, `{"generation":1,"limit":1,"tenant_id":"other"}`, `{"generation":1,"limit":1,"limit":2}`, `{"Generation":1,"limit":1}`} {
		if w := request(s, "POST", path, body, nil); w.Code != 400 || f.calls != 0 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	body := `{"generation":1,"limit":1}`
	if w := request(s, "POST", path, body, nil); w.Code != 200 || f.key.TenantID != "authenticated" || f.calls != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	f.fail = ErrNotReady
	if w := request(s, "POST", path, body, nil); w.Code != 409 {
		t.Fatal(w.Code, w.Body.String())
	}
	s, _ = New(f, f, f, resolver)
	if w := request(s, "POST", path, body, nil); w.Code != 422 {
		t.Fatal("missing capability accepted", w.Code)
	}
	s, _ = NewWithOptions(f, f, f, func(*http.Request) (string, error) { return "", errors.New("denied") }, Options{Relationships: f})
	before := f.calls
	if w := request(s, "POST", path, body, nil); w.Code != 401 || f.calls != before {
		t.Fatal("unauthorized discovery", w.Code)
	}
}
