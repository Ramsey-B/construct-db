package collectionapi

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type compoundPorts struct {
	relationshipPorts
	page schemacatalog.CompoundSuggestions
	err  error
}

func (f *compoundPorts) CompoundSuggestions(_ context.Context, c jsonprofile.Collection, _ schemacatalog.RelationDefinition) (schemacatalog.CompoundSuggestions, error) {
	f.calls++
	f.key.Collection = c
	return f.page, f.err
}
func TestCompoundDiscoveryHTTP(t *testing.T) {
	p := &compoundPorts{page: schemacatalog.CompoundSuggestions{LeftSource: "left", RightSource: "right", Extensions: [][]schemacatalog.RelationPair{{{Left: "account", Right: "realm", Type: "string"}}}}}
	v := &refinementFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "authenticated", nil }, Options{Relationships: p, RelationshipValidation: v})
	definition := `{"left":{"collection":"a","generation":1},"right":{"collection":"b","generation":2},"pairs":[{"left":"id","right":"owner","type":"string"}]}`
	suggestBody := `{"definition":` + definition + `}`
	body := `{"base":` + suggestBody + `,"discover":true}`
	if w := request(s, "POST", "/v2/collections/a/relationships/suggest", suggestBody, nil); w.Code != 200 || p.calls != 1 || v.calls != 0 || p.key.TenantID != "authenticated" {
		t.Fatal(w.Code, w.Body.String())
	}
	path := "/v2/collections/a/relationships/refine"
	w := request(s, "POST", path, body, nil)
	var out RelationshipRefinement
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Discovery == nil || out.Coverage != "metadata_generated_hypotheses_not_exhaustive" || v.calls != 2 || !out.Candidates[0].Comparison.LeftImproved {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, bad := range []string{strings.Replace(body, `"discover":true`, `"discover":true,"extensions":[[{"left":"x","right":"y","type":"string"}]]`, 1), strings.Replace(body, `"discover":true`, `"Discover":true`, 1)} {
		before := p.calls
		if w := request(s, "POST", path, bad, nil); w.Code != 400 || p.calls != before {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	p.page.LeftSource = "old"
	w = request(s, "POST", path, body, nil)
	if w.Code != 409 || strings.Contains(w.Body.String(), `"candidates"`) {
		t.Fatal("mixed generation metadata", w.Code, w.Body.String())
	}
	p.page.LeftSource = "left"
	p.page.Extensions = nil
	w = request(s, "POST", path, body, nil)
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.Candidates) != 0 || out.Discovery == nil {
		t.Fatal("empty search not explicit", w.Code, w.Body.String())
	}
	p.err = ErrNotReady
	before := v.calls
	if w := request(s, "POST", path, body, nil); w.Code != 409 || v.calls != before {
		t.Fatal(w.Code, w.Body.String())
	}
	s.options.Relationships = &relationshipPorts{}
	if w := request(s, "POST", path, body, nil); w.Code != 422 {
		t.Fatal(w.Code, w.Body.String())
	}
}
