package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestQuestionOptionalInputs(t *testing.T) {
	for _, tc := range []struct {
		name, body          string
		status, rows, bytes int
		discover            bool
	}{
		{"question-only", `{"question":"How many things?"}`, 200, 100, 1 << 20, true},
		{"legacy-discovery", `{"question":"q","discover":true}`, 200, 100, 1 << 20, true},
		{"scope-only", `{"question":"q","scope":[{"collection":"things"}]}`, 200, 100, 1 << 20, false},
		{"rows-only", `{"question":"q","limits":{"rows":1}}`, 200, 1, 1 << 20, true},
		{"bytes-only", `{"question":"q","limits":{"bytes":4096}}`, 200, 100, 4096, true},
		{"empty-budgets", `{"question":"q","limits":{}}`, 200, 100, 1 << 20, true},
		{"explicit-zero", `{"question":"q","limits":{"rows":0}}`, 400, 0, 0, false},
		{"explicit-negative", `{"question":"q","limits":{"bytes":-1}}`, 400, 0, 0, false},
		{"over-budget", `{"question":"q","limits":{"rows":1001}}`, 400, 0, 0, false},
		{"contradictory-scope", `{"question":"q","discover":true,"scope":[{"collection":"things"}]}`, 400, 0, 0, false},
		{"disabled-discovery", `{"question":"q","discover":false}`, 400, 0, 0, false},
		{"unknown-option", `{"question":"q","max_collections":99}`, 400, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := questionFixture(t)
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				if tc.discover && calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				}
				if strings.Contains(string(body), `"collection-discovery-v1"`) {
					plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
					return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
				}
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
			}))
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", tc.body, nil)
			if w.Code != tc.status {
				t.Fatal(w.Code, w.Body.String())
			}
			if tc.status != 200 {
				if calls != 0 || p.executions != 0 {
					t.Fatal("invalid input reached provider/executor")
				}
				return
			}
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || out.Result.Count != 42 || out.Limits.Rows != tc.rows || out.Limits.Bytes != tc.bytes || p.query.Limits != out.Limits || (out.Discovery != nil) != tc.discover {
				t.Fatal(w.Body.String())
			}
		})
	}
}

func TestQuestionPolicyBudgets(t *testing.T) {
	for _, p := range []QuestionPolicy{{MaxCollections: queryspec.MaxTreeCollections + 1}, {MaxCollections: -1}, {DiscoveryCalls: 1}, {DiscoveryCalls: 33}, {DefaultRows: 1001}, {DefaultRows: 20, MaxRows: 10}, {DefaultBytes: 200, MaxBytes: 100}, {MaxBytes: 9 << 20}} {
		if _, err := p.Normalize(); err == nil {
			t.Fatal("invalid policy accepted", p)
		}
	}
	p, _ := questionFixture(t)
	s := questionServer(t, p, nil)
	s.options.Questions = QuestionPolicy{MaxCollections: 2, DefaultRows: 5, DefaultBytes: 1024, MaxRows: 10, MaxBytes: 2048, DiscoveryCalls: 3}
	var in questionInput
	_ = json.Unmarshal([]byte(`{"question":"q"}`), &in)
	out, err := s.normalizeQuestion(in)
	if err != nil || out.Limits.Rows != 5 || out.Limits.Bytes != 1024 {
		t.Fatal(out, err)
	}
	for _, body := range []string{`{"question":"q","limits":{"rows":11}}`, `{"question":"q","scope":[{"collection":"a"},{"collection":"b"},{"collection":"c"}]}`} {
		in = questionInput{}
		_ = json.Unmarshal([]byte(body), &in)
		if _, err := s.normalizeQuestion(in); err == nil {
			t.Fatal("deployment budget bypassed")
		}
	}
	for _, schema := range []map[string]any{discoverySchema(map[string]int64{"a": 1, "b": 1, "c": 1}, nil, nil), discoveryFieldSchema(map[string]int64{"a": 1, "b": 1, "c": 1}, nil, nil)} {
		s.boundDiscoverySchema(schema)
		for _, branch := range schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any) {
			props := branch.(map[string]any)["properties"].(map[string]any)
			if cols, ok := props["collections"].(map[string]any); ok && cols["maxItems"] != 2 {
				t.Fatal("model schema escaped deployment policy")
			}
		}
	}
}

func TestQuestionPolicyNavigationBeyondPreparedCandidates(t *testing.T) {
	// Prepared query metadata must not turn an incomplete neighborhood into the
	// entire inventory. A known frontier and unresolved named endpoint can still
	// be explored without changing any executable scope or approval boundary.
	schema := discoveryQuerySchema(map[string]int64{"root": 1, "middle": 1}, nil, map[string]bool{"root": true}, QuestionContext{Collections: []QuestionCollection{{Collection: "root"}, {Collection: "middle"}}})
	canInspect, canResolve := false, false
	for _, branch := range schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any) {
		props := branch.(map[string]any)["properties"].(map[string]any)
		action := props["action"].(map[string]any)["enum"].([]string)[0]
		if action == "inspect" {
			ids := props["collection"].(map[string]any)["enum"].([]string)
			canInspect = len(ids) == 1 && ids[0] == "middle"
		}
		canResolve = canResolve || action == "resolve"
	}
	if !canInspect || !canResolve || !strings.Contains(discoveryQueryInstructions, "not loaded yet, NOT unpublished") {
		t.Fatal("partial prepared scope incorrectly terminates discovery")
	}
}

func TestQuestionPolicyEnforcesConfiguredDiscoveryCalls(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
		var meta discoveryContext
		if err := json.Unmarshal(body, &meta); err != nil || meta.CallsRemaining != 3-calls {
			t.Fatal("remaining budget not supplied to model", string(body))
		}
		calls++
		return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: strings.Repeat("a", calls)}}), nil
	}))
	s.options.Questions.DiscoveryCalls = 3
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"q"}`, nil)
	var out QuestionResult
	if json.Unmarshal(w.Body.Bytes(), &out) != nil || w.Code != 200 || out.Reason != "metadata_budget" || calls != 3 || p.executions != 0 || out.Limits.Rows != 100 {
		t.Fatal("configured inference budget bypassed", w.Code, w.Body.String(), calls)
	}
}

type policyChainMeaning struct {
	questionMeaning
	partial string
	reads   int
}

func (m *policyChainMeaning) Relations(_ context.Context, _ string, q schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.reads++
	p := schemacatalog.RelationPage{}
	for i := 1; i < 10; i++ {
		left, right := fmt.Sprintf("stage%d", i-1), fmt.Sprintf("stage%d", i)
		if q.Collection == left || q.Collection == right {
			p.Relations = append(p.Relations, schemacatalog.DeclaredRelation{ID: fmt.Sprintf("edge%d", i), Revision: 1, State: "approved", Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: left}, Right: schemacatalog.RelationEndpoint{Collection: right}}})
		}
	}
	if q.Collection == m.partial {
		p.NextID = "more"
	}
	return p, nil
}

func TestQuestionPolicyBoundedLookAhead(t *testing.T) {
	for _, partial := range []string{"", "stage4"} {
		t.Run("partial="+partial, func(t *testing.T) {
			p, _ := questionFixture(t)
			s := questionServer(t, p, nil)
			m := &policyChainMeaning{questionMeaning: questionMeaning{revision: 1}, partial: partial}
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" || q.ExactCollection == "" {
					t.Fatal("look-ahead escaped exact authorized namespace")
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			known := map[string]int64{"stage0": 7, "stage1": 7}
			next, inspections := s.expandDiscoveryFrontier(context.Background(), "tenant", known, map[string]bool{"stage0": true})
			if len(known) != 2 || m.reads > 6 {
				t.Fatal("mutated admitted scope or walked past look-ahead bound", known, m.reads)
			}
			if partial != "" {
				if len(next) != 2 || len(inspections) != 0 {
					t.Fatal("late partial read leaked speculative candidates")
				}
			} else if len(next) != 8 || len(inspections) != 6 || next["stage7"] != 7 || next["stage8"] != 0 {
				t.Fatal("did not expose exactly the bounded chain", next, len(inspections))
			}
		})
	}
}
