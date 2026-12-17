package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"jsonstorage/internal/schemacatalog"
	"net/http"
	"testing"
)

type meaningFake struct {
	Meaning
	calls          int
	actor, tenant  string
	relationSearch schemacatalog.RelationSearch
}

func (f *meaningFake) Relations(_ context.Context, _ string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	f.relationSearch = in
	definition := schemacatalog.RelationDefinition{
		Left:  schemacatalog.RelationEndpoint{Collection: "devices", Generation: 2},
		Right: schemacatalog.RelationEndpoint{Collection: "users", Generation: 3},
		Pairs: []schemacatalog.RelationPair{{Left: "owner", Right: "id", Type: "string"}},
	}
	return schemacatalog.RelationPage{
		Relations: []schemacatalog.DeclaredRelation{
			{ID: "owner", Revision: 2, State: "approved", Definition: definition, Actor: "operator"},
			{ID: "inferred-owner", Revision: 4, State: "system_inferred", Definition: definition, Actor: "system"},
		},
		ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy,
		Freshness:       "revalidate_at_execution",
	}, nil
}

func (f *meaningFake) PutDescription(_ context.Context, tenant, id, actor string, in schemacatalog.DescriptionWrite) (schemacatalog.Description, error) {
	f.calls++
	f.actor = actor
	f.tenant = tenant
	return schemacatalog.Description{ID: id, Text: in.Text, Actor: actor}, nil
}

func (f *meaningFake) PutRelation(_ context.Context, tenant, id, actor string, in schemacatalog.RelationWrite) (schemacatalog.DeclaredRelation, error) {
	f.calls++
	return schemacatalog.DeclaredRelation{ID: id, Definition: in.Definition}, nil
}

func TestTransformStrictEnvelopes(t *testing.T) {
	p := &fakePorts{}
	m := &meaningFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Meaning: m, AuthorizeMeaning: func(*http.Request, string) (string, error) { return "operator", nil }})
	for _, bad := range []string{`{"operator":"join_segments_v1","fields":["a"],"separator":":","sql":"drop"}`, `{"Operator":"join_segments_v1","fields":["a"],"separator":":"}`, `{"operator":"join_segments_v1","Fields":["a"],"separator":":"}`, `[]`, `"script"`} {
		body := `{"definition":{"pairs":[{"type":"string","right":"b","left_transform":` + bad + `}]}}`
		before := m.calls
		w := request(s, "PUT", "/v2/relationships/r", body, nil)
		if w.Code != 400 || m.calls != before {
			t.Fatal(w.Code, bad)
		}
	}
	body := `{"definition":{"pairs":[{"type":"string","right":"b","left_transform":{"operator":"join_segments_v1","fields":["a"],"separator":":"}}]}}`
	if w := request(s, "PUT", "/v2/relationships/r", body, nil); w.Code != 200 || m.calls != 1 {
		t.Fatal(w.Code, m.calls)
	}
}
func TestMeaningAuthorityAndStrictEnvelope(t *testing.T) {
	p := &fakePorts{}
	m := &meaningFake{}
	resolver := func(*http.Request) (string, error) { return "tenant", nil }
	s, _ := NewWithOptions(p, p, p, resolver, Options{Meaning: m})
	body := `{"scope":{"collections":[]},"text":"context","expected_revision":0}`
	if w := request(s, "PUT", "/v2/descriptions/note", body, nil); w.Code != 403 || m.calls != 0 {
		t.Fatal(w.Code, m.calls)
	}
	s.options.AuthorizeMeaning = func(_ *http.Request, action string) (string, error) {
		if action != "description.write" {
			return "", errors.New("denied")
		}
		return "host-actor", nil
	}
	if w := request(s, "PUT", "/v2/descriptions/note", body, nil); w.Code != 200 || m.actor != "host-actor" || m.tenant != "tenant" {
		t.Fatal(w.Code, m)
	}
	for _, bad := range []string{`{"scope":{},"text":"x","actor":"admin"}`, `{"scope":{},"text":"a","text":"b"}`, `{"scope":{"Collections":[]},"text":"a"}`, `{"scope":{},"Text":"a"}`} {
		before := m.calls
		if w := request(s, "PUT", "/v2/descriptions/note", bad, nil); w.Code != 400 || m.calls != before {
			t.Fatal(w.Code, bad)
		}
	}
	if w := request(s, "POST", "/v2/relationships/r/approve", `{"expected_revision":1}`, nil); w.Code != 403 {
		t.Fatal(w.Code)
	}
}

func TestRelationshipSearchPreservesAuthoritativeEdgeStates(t *testing.T) {
	p := &fakePorts{}
	m := &meaningFake{}
	s, _ := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Meaning: m})
	w := request(s, "POST", "/v2/relationships/search", `{"collection":"devices","limit":100}`, nil)
	if w.Code != http.StatusOK || m.relationSearch.Collection != "devices" || m.relationSearch.State != "" {
		t.Fatal(w.Code, m.relationSearch)
	}
	var page schemacatalog.RelationPage
	if json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Relations) != 2 || page.Relations[0].State != "approved" || page.Relations[1].State != "system_inferred" {
		t.Fatal(w.Body.String())
	}
}
