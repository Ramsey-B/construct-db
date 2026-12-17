package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type wideQuestionCatalog struct {
	*questionPorts
	reads            []FieldSearch
	source           string
	badPage          string
	changeAfterEmpty bool
}

func (p *wideQuestionCatalog) Schema(ctx context.Context, c jsonprofile.Collection, after []After) (Schema, error) {
	g, err := p.questionPorts.Schema(ctx, c, after)
	if p.source != "" {
		g.Source = p.source
	}
	return g, err
}
func (p *wideQuestionCatalog) Fields(_ context.Context, c jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	if c.TenantID != "tenant" || (c.CollectionID != "things" && c.CollectionID != "related") {
		return FieldPage{}, ErrMissing
	}
	p.reads = append(p.reads, q)
	out := FieldPage{Generation: 7, Source: "private-snapshot", CoverageComplete: true, Fields: []jsonprofile.Field{}}
	if c.CollectionID == "related" {
		return out, nil
	}
	for _, f := range p.page.Fields {
		if f.Path <= q.AfterPath || !strings.Contains(strings.ToLower(f.Path), strings.ToLower(q.Text)) {
			continue
		}
		if len(out.Fields) == q.Limit {
			out.NextPath = out.Fields[len(out.Fields)-1].Path
			break
		}
		out.Fields = append(out.Fields, f)
	}
	if q.Limit == questionFieldPageSize {
		if p.changeAfterEmpty && len(out.Fields) == 0 {
			p.source = "changed-after-empty-page"
		}
		switch p.badPage {
		case "source":
			out.Source = "other"
		case "generation":
			out.Generation++
		case "coverage":
			out.CoverageComplete = false
		case "cursor":
			out.NextPath = "invented"
		}
	}
	return out, nil
}
func wideQuestionFixture(t *testing.T) (*wideQuestionCatalog, string) {
	t.Helper()
	doc := map[string]any{}
	for i := 0; i < 180; i++ {
		doc[fmt.Sprintf("attr%03d", i)] = i
	}
	doc["zzReadings"] = []any{map[string]any{"sensor": "alpha", "value": 17}}
	raw, _ := json.Marshal(doc)
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}, Slice: "one", Snapshot: "private-snapshot"}, jsonprofile.DefaultLimits())
	if err := p.Observe(raw); err != nil {
		t.Fatal(err)
	}
	fields := p.SummaryWithExamples().Fields
	id := ""
	for _, f := range fields {
		if f.Path == `$["zzReadings"][]["value"]` {
			id = f.ID
		}
	}
	if id == "" {
		t.Fatal("fixture target absent")
	}
	return &wideQuestionCatalog{questionPorts: &questionPorts{state: "ready", page: FieldPage{Generation: 7, Source: "private-snapshot", CoverageComplete: true, Fields: fields}}}, id
}
func fieldDecision(queries ...QuestionFieldLookup) []byte {
	b, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": map[string]any{"status": "fields", "searches": queries}})
	return b
}

type treeQuestionCatalog struct {
	*wideQuestionCatalog
	treeReads int
}

func (p *treeQuestionCatalog) FieldChildren(_ context.Context, c jsonprofile.Collection, search schemacatalog.ChildSearch) (schemacatalog.ChildPage, error) {
	p.treeReads++
	if c.TenantID != "tenant" || c.CollectionID != "things" || search.Revision != 7 || search.Parent != "$" || search.AfterPath != "" || search.Limit != questionFieldPageSize {
		return schemacatalog.ChildPage{}, ErrInvalid
	}
	return schemacatalog.ChildPage{
		Header: schemacatalog.Generation{Revision: 7, Profile: jsonprofile.Summary{Source: jsonprofile.Source{Collection: c, Snapshot: "private-snapshot"}, Complete: true}},
		Nodes:  []schemacatalog.FieldNode{{Path: `$["zzReadings"]`, Parent: "$", Label: "zzReadings", Depth: 1, ChildCount: 1, Leaf: true, Types: map[string]int64{"array": 1}}},
	}, nil
}

func fieldNodeDecision(queries ...QuestionFieldNodeLookup) []byte {
	b, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": map[string]any{"status": "field_children", "searches": queries}})
	return b
}

func TestQuestionWideSchemaTreeGuidesBoundedFieldRetrieval(t *testing.T) {
	base, id := wideQuestionFixture(t)
	catalog := &treeQuestionCatalog{wideQuestionCatalog: base}
	calls := 0
	s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		var meta questionFieldContext
		if json.Unmarshal(body, &meta) != nil {
			t.Fatal("metadata")
		}
		switch calls {
		case 1:
			return fieldNodeDecision(QuestionFieldNodeLookup{Collection: "things", Parent: "$"}), nil
		case 2:
			if len(meta.Navigation.TreeSearches) != 1 || len(meta.Navigation.TreeSearches[0].Nodes) != 1 || meta.Navigation.TreeSearches[0].Nodes[0].Label != "zzReadings" {
				t.Fatalf("tree evidence absent: %s", body)
			}
			return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "zzReadings"}), nil
		default:
			return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "gt", Value: json.RawMessage("10")}}}), nil
		}
	}))
	s.catalog = catalog
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 200 || calls != 3 || catalog.treeReads != 1 || base.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, catalog.treeReads, base.executions)
	}
}

func TestQuestionWideFields(t *testing.T) {
	for _, test := range []string{"search", "page", "unknown", "inventedID", "inventedCursor", "changedFilter", "duplicate", "scope", "source", "generation", "coverage", "cursor", "driftBefore", "driftAfter", "budget", "providerError"} {
		t.Run(test, func(t *testing.T) {
			p, id := wideQuestionFixture(t)
			calls := 0
			s := questionServer(t, p.questionPorts, proposalFunc(func(ctx context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				var meta questionFieldContext
				if json.Unmarshal(b, &meta) != nil || !meta.Collections[0].FieldsPartial || strings.Contains(string(b), "private-snapshot") || strings.Contains(string(b), "alpha") {
					t.Fatal("metadata privacy/coverage", string(b))
				}
				q := QuestionFieldLookup{Collection: "things", Text: "zzReadings"}
				if calls == 1 {
					if len(meta.Collections[0].Fields) != 0 {
						t.Fatal("full schema sent")
					}
					switch test {
					case "page", "changedFilter":
						q.Text = "attr"
					case "scope":
						q.Collection = "other"
					case "inventedCursor":
						q.AfterPath = "invented"
					case "duplicate":
						return fieldDecision(q, q), nil
					case "unknown":
						q.Text = "noSuchField"
					case "source", "generation", "coverage", "cursor":
						p.badPage = test
					case "driftBefore":
						p.source = "new"
					case "providerError":
						return nil, fmt.Errorf("private error")
					}
					return fieldDecision(q), nil
				}
				if test == "page" || test == "changedFilter" {
					if calls == 2 {
						page := meta.Navigation.Searches[0]
						if len(page.FieldIDs) != 16 || page.NextPath == "" {
							t.Fatal("missing bounded page")
						}
						q.Text = "attr"
						q.AfterPath = page.NextPath
						if test == "changedFilter" {
							q.Text = "zzReadings"
						}
						return fieldDecision(q), nil
					}
					q.Text = "attr020"
					if calls == 3 {
						return fieldDecision(q), nil
					}
					for _, f := range meta.Collections[0].Fields {
						if f.Path == `$["attr020"]` {
							id = f.ID
						}
					}
				}
				if test == "budget" {
					q.Text = fmt.Sprintf("attr%03d", calls)
					return fieldDecision(q), nil
				}
				if test == "unknown" {
					if len(meta.Navigation.Searches[0].FieldIDs) != 0 {
						t.Fatal("empty search invented fields")
					}
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context","clarification":"Required field is unresolved."}}`), nil
				}
				found := false
				for _, f := range meta.Collections[0].Fields {
					if f.ID == id {
						found = true
						if test == "search" && (len(f.Arrays) != 1 || !f.ExactInt64) {
							t.Fatal("lost array/type evidence")
						}
					}
					if f.Examples != nil {
						t.Fatal("ungranted examples")
					}
				}
				if !found {
					t.Fatal("target not retrieved")
				}
				if test == "inventedID" {
					id = "invented"
				}
				return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "gt", Value: json.RawMessage("10")}}}), nil
			}))
			s.catalog = p
			if test == "driftAfter" {
				s.executor = wideDriftExecutor{p}
			}
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			switch test {
			case "search", "page":
				if w.Code != 200 || out.Status != "answered" || p.executions != 1 || out.FieldNavigation == nil || out.FieldNavigation.Exhaustive || out.Result.Count != 42 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "source", "generation", "coverage", "cursor", "driftBefore", "driftAfter":
				if w.Code != 409 || out.Result != nil {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				reason := "invalid_proposal"
				if test == "unknown" {
					reason = "insufficient_context"
				}
				if test == "budget" {
					reason = "metadata_budget"
				}
				if test == "providerError" {
					reason = "provider_unavailable"
				}
				if w.Code != 200 || out.Reason != reason || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
			if calls > 6 {
				t.Fatal("unbounded calls")
			}
			for _, q := range p.reads {
				if q.Limit != 64 && q.Limit != 16 {
					t.Fatal("unbounded read")
				}
			}
		})
	}
}

type wideDriftExecutor struct{ p *wideQuestionCatalog }

func TestQuestionFieldCursorSchemaIsProviderNeutral(t *testing.T) {
	schema := questionFieldSchema(QuestionContext{Collections: []QuestionCollection{{Collection: "things"}}}, true)
	branches := schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any)
	lookup := branches[2].(map[string]any)["properties"].(map[string]any)["searches"].(map[string]any)["items"].(map[string]any)
	cursor := lookup["properties"].(map[string]any)["after_path"].(map[string]any)
	if cursor["type"] != "string" || cursor["enum"] != nil {
		t.Fatal("literal quoted paths must stay in context, not provider-restricted enums")
	}
	// TestQuestionWideFields separately proves invented and changed-filter
	// continuations still refuse despite this intentionally broad wire schema.
}

func TestQuestionWideFieldRetentionBound(t *testing.T) {
	p, _ := wideQuestionFixture(t)
	s := questionServer(t, p.questionPorts, nil)
	s.catalog = p
	in := QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}
	deny := func(jsonprofile.Collection, string) bool { return false }
	prepared, err := s.prepareQuestionMetadata(context.Background(), "tenant", in, deny, true)
	if err != nil {
		t.Fatal(err)
	}
	trace := &QuestionFieldNavigation{}
	cursor := ""
	for page := 0; page < 9; page++ {
		err = s.loadQuestionFields(context.Background(), "tenant", prepared, QuestionFieldLookup{Collection: "things", AfterPath: cursor}, trace, deny)
		if page == 8 {
			if !errors.Is(err, errQuestionMetadataBudget) || len(prepared.fields["things"]) != 128 {
				t.Fatal("field cap", err, len(prepared.fields["things"]))
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		cursor = trace.Searches[len(trace.Searches)-1].NextPath
	}
}
func TestQuestionWideExampleGrants(t *testing.T) {
	for _, audience := range []string{"caller", "model", "stale"} {
		t.Run(audience, func(t *testing.T) {
			p, id := wideQuestionFixture(t)
			examples := &questionExamples{stale: audience == "stale"}
			calls := 0
			s := questionServer(t, p.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				if strings.Contains(string(b), "explicitly_granted_example") != (calls > 1 && audience == "model") {
					t.Fatal("example exposure")
				}
				if calls == 1 {
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "zzReadings"}), nil
				}
				return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}), nil
			}))
			s.catalog = p
			s.options.Examples = examples
			s.options.AuthorizeExamples = func(_ *http.Request, c jsonprofile.Collection, field, got string) error {
				if c.TenantID == "tenant" && c.CollectionID == "things" && field == id && got == "model" && audience != "caller" {
					return nil
				}
				return ErrInvalid
			}
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			if audience == "stale" {
				if w.Code != 409 || calls != 1 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			} else if w.Code != 200 || p.executions != 1 {
				t.Fatal(w.Code, w.Body.String())
			}
			want := 1
			if audience == "caller" {
				want = 0
			}
			if examples.calls != want {
				t.Fatal("unexpected example fetches", examples.calls)
			}
		})
	}
}

func TestQuestionWideDiscoveryHandoff(t *testing.T) {
	for _, mode := range []string{"answer", "scope", "cursor", "duplicate", "notOffered", "note", "postNote", "revoked", "postRevoked", "sharedBudget"} {
		t.Run(mode, func(t *testing.T) {
			p, id := wideQuestionFixture(t)
			m := &discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}
			calls := 0
			s := questionServer(t, p.questionPorts, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Text: "things", Limit: 20}}), nil
				}
				if calls == 2 {
					q := QuestionFieldLookup{Collection: "things", Text: "zzReadings"}
					if mode == "scope" {
						q.Collection = "related"
					}
					if mode == "cursor" {
						q.AfterPath = "invented"
					}
					queries := []QuestionFieldLookup{q}
					if mode == "duplicate" {
						queries = append(queries, q)
					}
					return discoveryProposal(discoveryDecision{Action: "select_fields", Collections: []string{"things"}, FieldSearches: queries}), nil
				}
				var meta questionFieldContext
				if json.Unmarshal(body, &meta) != nil || meta.Navigation == nil || len(meta.Navigation.Searches) < 1 {
					t.Fatal("missing initial field page")
				}
				if mode == "note" {
					m.revision++
				}
				if mode == "revoked" {
					m.revoked = true
				}
				if mode == "sharedBudget" {
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: fmt.Sprintf("attr%03d", calls)}), nil
				}
				return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "gt", Value: json.RawMessage("10")}}}), nil
			}))
			s.catalog = p
			s.options.Meaning = m
			if mode == "notOffered" {
				small, _ := questionFixture(t)
				s.catalog = small
			}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if q.ExactCollection != "" {
					q.Text = q.ExactCollection
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.Text, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			if strings.HasPrefix(mode, "post") {
				s.executor = discoveryAfterExecutor{Executor: p, after: func() {
					if mode == "postNote" {
						m.revision++
					} else {
						m.revoked = true
					}
				}}
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer":
				if w.Code != 200 || out.Status != "answered" || calls != 3 || out.Attempts != 3 || len(out.FieldNavigation.Searches) != 1 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "note", "postNote", "revoked", "postRevoked":
				if w.Code != 409 || out.Result != nil {
					t.Fatal(w.Code, w.Body.String())
				}
			case "sharedBudget":
				if w.Code != 200 || out.Reason != "metadata_budget" || calls != discoveryCalls+1 || out.Attempts != discoveryCalls+1 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String(), calls)
				}
			default:
				if w.Code != 200 || out.Reason != "invalid_proposal" || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}

func (e wideDriftExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	out, err := e.p.Execute(ctx, c, q)
	e.p.source = "new"
	return out, err
}
