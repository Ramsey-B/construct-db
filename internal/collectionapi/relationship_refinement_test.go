package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type refinementFake struct {
	calls  int
	change func(int, *RelationshipValidation)
	err    error
}

func (f *refinementFake) ValidateRelationship(_ context.Context, c jsonprofile.Collection, in RelationshipValidationRequest) (RelationshipValidation, error) {
	f.calls++
	if c.TenantID != "authenticated" {
		panic("tenant not inherited")
	}
	n := int64(8 * len(in.Definition.Pairs))
	p := schemacatalog.ExactKeyPopulation{Records: 16, KeyedRecords: 16, DistinctKeys: n, MaxMultiplicity: 16 / n, MatchedRecords: 16}
	pairs := "16"
	if n == 8 {
		p.DuplicateKeys = 8
		pairs = "32"
	}
	v := RelationshipValidation{Definition: in.Definition, Complete: true, LeftSource: "left", RightSource: "right", Evidence: schemacatalog.ExactRelationshipEvidence{Algorithm: "exact_grouped_keys_v1", Left: p, Right: p, MatchedDistinctKeys: n, JoinPairs: pairs, MaxMatchesPerLeft: 16 / n, MaxMatchesPerRight: 16 / n}}
	if f.change != nil {
		f.change(f.calls, &v)
	}
	return v, f.err
}

func TestRelationshipRefinementHTTP(t *testing.T) {
	body := `{"base":{"definition":{"left":{"collection":"a","generation":1},"right":{"collection":"b","generation":2},"pairs":[{"left":"id","right":"owner","type":"string"}]}},"extensions":[[{"left":"account","right":"realm","type":"string"}]]}`
	path := "/v2/collections/a/relationships/refine"
	p := &fakePorts{}
	f := &refinementFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "authenticated", nil }, Options{RelationshipValidation: f})
	w := request(s, "POST", path, body, nil)
	var out RelationshipRefinement
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || f.calls != 2 || len(out.Candidates) != 1 || !out.Candidates[0].Comparison.LeftImproved || out.Candidates[0].Comparison.Executable {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, bad := range []string{
		strings.Replace(body, `"base":`, `"tenant":"forged","base":`, 1),
		strings.Replace(body, `"generation":1`, `"Generation":1`, 1),
		strings.Replace(body, `"collection":"a"`, `"collection":"other"`, 1),
		strings.Replace(body, `"left":"account"`, `"left":"id"`, 1),
		strings.Replace(body, `"extensions":[[{"left":"account","right":"realm","type":"string"}]]`, `"extensions":[[]]`, 1),
		strings.Replace(body, `"extensions":[[{"left":"account","right":"realm","type":"string"}]]`, `"extensions":[]`, 1),
	} {
		before := f.calls
		if w := request(s, "POST", path, bad, nil); w.Code != 400 || f.calls != before {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	var in RelationshipRefinementRequest
	json.Unmarshal([]byte(body), &in)
	ext := in.Extensions[0]
	for i := 0; i < 8; i++ {
		in.Extensions = append(in.Extensions, ext)
	}
	b, _ := json.Marshal(in)
	if w := request(s, "POST", path, string(b), nil); w.Code != 400 {
		t.Fatal(w.Code)
	}
	in.Extensions = in.Extensions[:2]
	b, _ = json.Marshal(in)
	if w := request(s, "POST", path, string(b), nil); w.Code != 400 {
		t.Fatal(w.Code)
	}
	// The accepted ceiling is nine validations, not an unbounded search.
	in.Extensions = nil
	for i := 0; i < 8; i++ {
		in.Extensions = append(in.Extensions, []schemacatalog.RelationPair{{Left: fmt.Sprint("scope", i), Right: fmt.Sprint("scope", i), Type: "string"}})
	}
	b, _ = json.Marshal(in)
	f.calls = 0
	if w := request(s, "POST", path, string(b), nil); w.Code != 200 || f.calls != 9 {
		t.Fatal(w.Code, w.Body.String(), f.calls)
	}
	// Reordered additions are the same hypothesis; do not scan twice.
	in.Extensions = [][]schemacatalog.RelationPair{{ext[0], {Left: "region", Right: "region", Type: "string"}}, {{Left: "region", Right: "region", Type: "string"}, ext[0]}}
	b, _ = json.Marshal(in)
	before := f.calls
	if w := request(s, "POST", path, string(b), nil); w.Code != 400 || f.calls != before {
		t.Fatal(w.Code, w.Body.String(), f.calls)
	}
	for _, tc := range []struct {
		name   string
		status int
		edit   func(*RelationshipValidation)
	}{
		{"changed_cut", 409, func(v *RelationshipValidation) { v.LeftSource = "changed" }},
		{"changed_definition", 409, func(v *RelationshipValidation) { v.Definition.Left.Generation++ }},
		{"incomplete", 409, func(v *RelationshipValidation) { v.Complete = false }},
		{"bad_evidence", 409, func(v *RelationshipValidation) { v.Evidence.JoinPairs = "-1" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.calls = 0
			f.change = func(n int, v *RelationshipValidation) {
				if n == 2 {
					tc.edit(v)
				}
			}
			w := request(s, "POST", path, body, nil)
			if w.Code != tc.status || strings.Contains(w.Body.String(), `"candidates"`) {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	// Cancellation even after the final adapter response must not publish a result.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.calls = 0
	f.change = func(n int, _ *RelationshipValidation) {
		if n == 2 {
			cancel()
		}
	}
	r := httptest.NewRequest("POST", path, strings.NewReader(body)).WithContext(ctx)
	w = httptest.NewRecorder()
	s.ServeHTTP(w, r)
	if w.Code == 200 || strings.Contains(w.Body.String(), `"candidates"`) {
		t.Fatal(w.Code, w.Body.String())
	}
	f.change = nil
	f.err = ErrBudget
	if w := request(s, "POST", path, body, nil); w.Code != 422 {
		t.Fatal(w.Code, w.Body.String())
	}
	s.options.RelationshipValidation = nil
	if w := request(s, "POST", path, body, nil); w.Code != 422 {
		t.Fatal(w.Code)
	}
}
