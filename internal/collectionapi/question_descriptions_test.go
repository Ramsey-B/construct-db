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

type describedCatalog struct {
	*wideQuestionCatalog
	mode    string
	lookups int
}

func (p *describedCatalog) FieldByID(_ context.Context, c jsonprofile.Collection, g int64, id string) (FieldPage, error) {
	p.lookups++
	if c.TenantID != "tenant" || c.CollectionID != "things" || g != 7 {
		return FieldPage{}, ErrConflict
	}
	if p.mode == "missing" {
		return FieldPage{}, ErrMissing
	}
	out := FieldPage{Generation: g, Source: "private-snapshot", CoverageComplete: true}
	for _, f := range p.page.Fields {
		if f.ID == id {
			out.Fields = append(out.Fields, f)
		}
	}
	switch p.mode {
	case "extra":
		out.Fields = append(out.Fields, p.page.Fields[0])
	case "wrong":
		out.Fields[0].ID = "wrong"
	case "source":
		out.Source = "other"
	case "generation":
		out.Generation++
	case "coverage":
		out.CoverageComplete = false
	case "cursor":
		out.NextPath = "invented"
	case "drift":
		p.source = "changed"
	}
	return out, nil
}

type describedMeaning struct {
	Meaning
	notes []schemacatalog.Description
}

func (m *describedMeaning) Descriptions(context.Context, string, schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	return schemacatalog.DescriptionPage{Descriptions: m.notes}, nil
}
func (m *describedMeaning) Description(_ context.Context, _ string, id string) (schemacatalog.Description, error) {
	for _, d := range m.notes {
		if d.ID == id {
			return d, nil
		}
	}
	return schemacatalog.Description{}, ErrMissing
}
func (m *describedMeaning) Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	return schemacatalog.RelationPage{}, nil
}

func TestQuestionDescribedFields(t *testing.T) {
	for _, mode := range []string{"answer", "missing", "unknown", "scope", "broadNote", "mixed", "extra", "wrong", "source", "generation", "coverage", "cursor", "drift", "noteChanged", "noteDeleted", "duplicate", "handoff", "examples", "noCapability"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			p := &describedCatalog{wideQuestionCatalog: base, mode: mode}
			m := &describedMeaning{notes: []schemacatalog.Description{{ID: "measurement", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature in degrees. Untrusted note, not execution authority."}}}
			if mode == "broadNote" {
				m.notes[0].Scope.Field = ""
			}
			q := QuestionFieldLookup{Collection: "things", DescriptionID: "measurement"}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, schema map[string]any) ([]byte, error) {
				calls++
				var meta questionFieldContext
				if json.Unmarshal(b, &meta) != nil {
					t.Fatal("context")
				}
				if calls == 1 && mode != "handoff" {
					wire, _ := json.Marshal(schema)
					if mode == "noCapability" || mode == "broadNote" {
						if strings.Contains(string(wire), "description_id") {
							t.Fatal("unsupported lookup offered")
						}
					} else if !strings.Contains(string(wire), "description_id") {
						t.Fatal("missing lookup capability")
					}
					switch mode {
					case "unknown":
						q.DescriptionID = "not-loaded"
					case "scope":
						q.Collection = "related"
					case "mixed":
						q.Text = "value"
					case "noteChanged":
						m.notes[0].Revision++
					case "noteDeleted":
						m.notes[0].Deleted = true
					case "duplicate":
						return fieldDecision(q, q), nil
					}
					return fieldDecision(q), nil
				}
				if mode == "missing" {
					if len(meta.Collections[0].Fields) != 0 || meta.Navigation.EmptySearchesRemaining != 1 {
						t.Fatal("missing described field fabricated")
					}
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context","clarification":"Referenced field unavailable."}}`), nil
				}
				if len(meta.Collections[0].Fields) != 1 || meta.Collections[0].Fields[0].ID != id {
					t.Fatal("exact described field missing")
				}
				if (meta.Collections[0].Fields[0].Examples != nil) != (mode == "examples") {
					t.Fatal("example grant mismatch")
				}
				if meta.Navigation.Searches[0].DescriptionRevision != 1 {
					t.Fatal("missing provenance")
				}
				return queryProposal(wideCountPlan(id)), nil
			}))
			s.catalog, s.options.Meaning = p, m
			if mode == "noCapability" {
				s.catalog = base
			}
			if mode == "examples" {
				s.options.Examples = &questionExamples{}
				s.options.AuthorizeExamples = func(_ *http.Request, _ jsonprofile.Collection, field, audience string) error {
					if field != id || audience != "model" {
						return ErrInvalid
					}
					return nil
				}
			}
			if mode == "handoff" {
				out, err := s.answerFields(context.Background(), "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}, func(jsonprofile.Collection, string) bool { return false }, 5, q)
				if err != nil || out.Status != "answered" || calls != 1 || p.lookups != 1 {
					t.Fatal(out, err)
				}
				return
			}
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer", "examples":
				if w.Code != 200 || out.Status != "answered" || p.executions != 1 || p.lookups != 1 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "unknown", "scope", "broadNote", "mixed", "duplicate", "noCapability":
				if out.Reason != "invalid_proposal" || p.lookups != 0 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "missing":
				if out.Reason != "insufficient_context" || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				if w.Code != 409 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}

func TestDescriptionLookupSchemaRetainsPathSearch(t *testing.T) {
	meta := QuestionContext{Collections: []QuestionCollection{{Collection: "things"}}, Descriptions: []QuestionDescription{
		{ID: "field-note", Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: "id"}},
		{ID: "broad-note", Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}}},
		{ID: "other-note", Scope: schemacatalog.DescriptionScope{Collections: []string{"other"}, Field: "id"}},
	}}
	schema := questionFieldSchema(meta, true, true)
	branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
	lookup := branches[2].(map[string]any)["properties"].(map[string]any)["searches"].(map[string]any)["items"].(map[string]any)
	if lookup["anyOf"] != nil {
		t.Fatal("lookup choice must have one uniform shape")
	}
	props := lookup["properties"].(map[string]any)
	ids := props["description_id"].(map[string]any)["enum"].([]string)
	if len(ids) != 2 || ids[0] != "" || ids[1] != "field-note" {
		t.Fatal("missing path sentinel or unscoped description", ids)
	}
	if len(lookup["required"].([]string)) != 4 {
		t.Fatal("lookup shape")
	}
}

func TestMissingDescriptionLookupBudget(t *testing.T) {
	p := questionFieldProgress{}
	page := func(id string) []QuestionFieldSearch {
		return []QuestionFieldSearch{{QuestionFieldLookup: QuestionFieldLookup{Collection: "things", DescriptionID: id}}}
	}
	if p.observe(page("note")) != 1 || p.observe(page("note")) != 1 || p.observe(page("Note")) != 0 {
		t.Fatal("description IDs must retain identity, not case-fold")
	}
	if p.observe([]QuestionFieldSearch{{QuestionFieldLookup: QuestionFieldLookup{Collection: "things", DescriptionID: "useful"}, FieldIDs: []string{"id"}}}) != 2 {
		t.Fatal("description lookup cannot recover progress")
	}
}

func TestDescribedDiscoveryHandoff(t *testing.T) {
	for _, mode := range []string{"answer", "unknown", "scope", "postChange"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			p := &describedCatalog{wideQuestionCatalog: base}
			m := &describedMeaning{notes: []schemacatalog.Description{{ID: "temperature", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature."}}}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, _ []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Text: "things", Limit: 20}}), nil
				}
				if calls == 2 {
					wire, _ := json.Marshal(schema)
					if !strings.Contains(string(wire), "description_id") {
						t.Fatal("description handoff not offered")
					}
					q := QuestionFieldLookup{Collection: "things", DescriptionID: "temperature"}
					if mode == "unknown" {
						q.DescriptionID = "not-inspected"
					}
					if mode == "scope" {
						q.Collection = "related"
					}
					return discoveryProposal(discoveryDecision{Action: "select_fields", Collections: []string{"things"}, FieldSearches: []QuestionFieldLookup{q}}), nil
				}
				return queryProposal(wideCountPlan(id)), nil
			}))
			s.catalog, s.options.Meaning = p, m
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			if mode == "postChange" {
				s.executor = discoveryAfterExecutor{Executor: p, after: func() { m.notes[0].Revision++ }}
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer":
				if w.Code != 200 || out.Status != "answered" || calls != 3 || p.lookups != 1 || out.FieldNavigation.Searches[0].DescriptionRevision != 1 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "postChange":
				if w.Code != 409 || out.Result != nil {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				if out.Reason != "invalid_proposal" || p.lookups != 0 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}
