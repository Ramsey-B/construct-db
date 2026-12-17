package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/modelwire"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type proposalFunc func(context.Context, string, []byte, map[string]any) ([]byte, error)

func (f proposalFunc) ProposeStructured(ctx context.Context, instructions string, raw []byte, schema map[string]any) ([]byte, error) {
	return f(ctx, instructions, raw, schema)
}

type questionPorts struct {
	fakePorts
	page       FieldPage
	state      string
	executions int
	query      Query
	incomplete bool
}

func (p *questionPorts) Schema(_ context.Context, c jsonprofile.Collection, _ []After) (Schema, error) {
	if c.TenantID != "tenant" {
		return Schema{}, ErrMissing
	}
	return Schema{State: p.state, Generation: 7, Source: "private-snapshot", Complete: true}, nil
}
func (p *questionPorts) Fields(_ context.Context, _ jsonprofile.Collection, _ FieldSearch) (FieldPage, error) {
	return p.page, nil
}
func (p *questionPorts) Execute(_ context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	p.executions++
	p.query = q
	if c.TenantID != "tenant" {
		return Result{}, ErrMissing
	}
	return Result{Generation: q.Generation, Source: "private-snapshot", Count: 42, Complete: !p.incomplete}, p.fail
}
func questionFixture(t *testing.T) (*questionPorts, string) {
	t.Helper()
	p, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}, Slice: "one", Snapshot: "private-snapshot"}, jsonprofile.DefaultLimits())
	if err := p.Observe([]byte(`{"n":9007199254740993,"secret":"never_send_sample"}`)); err != nil {
		t.Fatal(err)
	}
	summary := p.SummaryWithExamples()
	id := ""
	for _, f := range summary.Fields {
		if f.Path == `$["n"]` {
			id = f.ID
		}
	}
	return &questionPorts{state: "ready", page: FieldPage{Generation: 7, Source: "private-snapshot", CoverageComplete: true, Fields: summary.Fields}}, id
}
func queryProposal(p queryspec.Plan) []byte {
	b, _ := json.Marshal(p)
	out, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": map[string]any{"status": "query", "plan": json.RawMessage(b)}})
	return out
}

func aggregateProposal(plans ...queryspec.Plan) []byte {
	out, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": map[string]any{"status": "aggregate", "combine": "sum_counts", "plans": plans}})
	return out
}

const questionBody = `{"question":"How many things?","scope":[{"collection":"things"}],"limits":{"rows":100,"bytes":100000}}`

func questionServer(t *testing.T, p *questionPorts, provider ModelProvider) *Server {
	t.Helper()
	s, err := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Planner: provider})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func TestQuestionProviderProtocols(t *testing.T) {
	for _, backend := range []string{"openai", "llama_cpp"} {
		t.Run(backend, func(t *testing.T) {
			p, _ := questionFixture(t)
			calls := 0
			model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				var in map[string]json.RawMessage
				if json.NewDecoder(r.Body).Decode(&in) != nil {
					t.Error("invalid wire")
				}
				if backend == "openai" && (r.URL.Path != "/v1/responses" || in["text"] == nil) {
					t.Error("responses protocol")
				}
				if backend == "llama_cpp" && (r.URL.Path != "/v1/chat/completions" || in["response_format"] == nil) {
					t.Error("local protocol")
				}
				b, _ := json.Marshal(in)
				// Both wire adapters must receive the same executor-capability
				// guidance; these are not provider-specific prompt exceptions.
				for _, capability := range []string{"lack of quotation marks alone is NOT ambiguity", "presence state: missing, explicit null, and present values are separate groups", "sentence-ending punctuation", "Unresolved pronouns use ambiguous_request", "is true"} {
					// JSON escapes instruction newlines, so test the independent
					// clauses that do not span lines in the source prompt.
					if !strings.Contains(strings.ReplaceAll(string(b), `\n`, " "), capability) {
						t.Error("missing shared planner capability", capability)
					}
				}
				for _, private := range []string{"never_send_sample", "private-snapshot", "operator-credential"} {
					if strings.Contains(string(b), private) {
						t.Error("private metadata exposure", private)
					}
				}
				proposal := string(queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left"}))
				w.Header().Set("Content-Type", "application/json")
				if backend == "openai" {
					json.NewEncoder(w).Encode(map[string]any{"status": "completed", "output": []any{map[string]any{"type": "message", "role": "assistant", "status": "completed", "content": []any{map[string]any{"type": "output_text", "text": proposal}}}}})
				} else {
					json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": proposal}}}})
				}
			}))
			defer model.Close()
			provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: backend, BaseURL: model.URL + "/v1", Model: "fixture", APIKey: "fixture-model-key", AllowRemote: true})
			if err != nil {
				t.Fatal(err)
			}
			s := questionServer(t, p, provider)
			w := request(s, "POST", "/v2/questions", questionBody, map[string]string{"Authorization": "Bearer operator-credential"})
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || w.Code != 200 || out.Status != "answered" || out.Result.Count != 42 || out.Attempts != 1 || calls != 1 || p.executions != 1 || p.query.Generation != 7 {
				t.Fatal(w.Code, w.Body.String())
			}
			if len(out.ExecutedQueries) != 1 || !reflect.DeepEqual(out.ExecutedQueries[0], p.query) {
				t.Fatal("executed request missing or changed", w.Body.String())
			}
			body, err := json.Marshal(out.ExecutedQueries[0])
			if err != nil {
				t.Fatal(err)
			}
			replay := request(s, "POST", "/v2/collections/things/queries/execute", string(body), nil)
			var replayed Result
			if replay.Code != 200 || json.Unmarshal(replay.Body.Bytes(), &replayed) != nil || calls != 1 || p.executions != 2 || !reflect.DeepEqual(replayed.ExecutedQueries, out.ExecutedQueries) {
				t.Fatal("replay must preserve bindings without calling model", replay.Body.String())
			}
		})
	}
}

func TestQuestionAdditiveSourceCountsRemainReplayable(t *testing.T) {
	p, field := questionFixture(t)
	plans := []queryspec.Plan{
		{Version: queryspec.JoinTreeV1, Collection: "defender_alerts", Output: "defender_alerts", Mode: "count", Predicates: []queryspec.Predicate{{Side: "defender_alerts", Field: field, Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}},
		{Version: queryspec.JoinTreeV1, Collection: "crowdstrike_detections", Output: "crowdstrike_detections", Mode: "count", Predicates: []queryspec.Predicate{{Side: "crowdstrike_detections", Field: field, Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}},
	}
	s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, _ []byte, schema map[string]any) ([]byte, error) {
		encoded, _ := json.Marshal(schema)
		if !strings.Contains(instructions, "sum_counts") || !strings.Contains(string(encoded), `"aggregate"`) {
			t.Fatal("aggregate contract was not offered")
		}
		return aggregateProposal(plans...), nil
	}))
	w := request(s, "POST", "/v2/questions", `{"question":"How many matching alerts are there across all tools?","scope":[{"collection":"defender_alerts"},{"collection":"crowdstrike_detections"}],"limits":{"rows":100,"bytes":100000}}`, nil)
	var out QuestionResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || out.Result == nil || out.Result.Count != 84 || p.executions != 2 {
		t.Fatal(w.Code, w.Body.String())
	}
	if out.Plan != nil || out.Combination == nil || out.Combination.Operator != "sum_counts" || out.Combination.QueryCount != 2 || len(out.ExecutedQueries) != 2 || out.ExecutedQueries[0].Plan.Output == out.ExecutedQueries[1].Plan.Output {
		t.Fatal("every bound branch must be visible and distinct", w.Body.String())
	}
}

func TestQuestionAdditiveSourceCountsRejectPartialOrDuplicateBranches(t *testing.T) {
	for _, tc := range []struct {
		name  string
		plans []queryspec.Plan
	}{
		{name: "partial", plans: []queryspec.Plan{
			{Version: queryspec.JoinTreeV1, Collection: "defender_alerts", Output: "defender_alerts", Mode: "count", Predicates: []queryspec.Predicate{{Side: "defender_alerts", Field: "FIELD", Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}},
			{Version: queryspec.JoinTreeV1, Collection: "defender_alerts", Output: "defender_alerts", Mode: "count", Predicates: []queryspec.Predicate{{Side: "defender_alerts", Field: "FIELD", Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}},
		}},
		{name: "mismatched_predicate", plans: []queryspec.Plan{
			{Version: queryspec.JoinTreeV1, Collection: "defender_alerts", Output: "defender_alerts", Mode: "count", Predicates: []queryspec.Predicate{{Side: "defender_alerts", Field: "FIELD", Op: queryspec.OpEqual, Value: json.RawMessage(`9007199254740993`)}}},
			{Version: queryspec.JoinTreeV1, Collection: "crowdstrike_detections", Output: "crowdstrike_detections", Mode: "count", Predicates: []queryspec.Predicate{{Side: "crowdstrike_detections", Field: "FIELD", Op: queryspec.OpEqual, Value: json.RawMessage(`7`)}}},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, field := questionFixture(t)
			for i := range tc.plans {
				tc.plans[i].Predicates[0].Field = field
			}
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				return aggregateProposal(tc.plans...), nil
			}))
			w := request(s, "POST", "/v2/questions", `{"question":"How many matching alerts are there across all tools?","scope":[{"collection":"defender_alerts"},{"collection":"crowdstrike_detections"}],"limits":{"rows":100,"bytes":100000}}`, nil)
			var out QuestionResult
			if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "abstained" || out.Reason != "invalid_proposal" || p.executions != 0 {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
}

func TestQuestionBareBooleanOnStringFieldBindsSpelling(t *testing.T) {
	prof, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}, Slice: "one", Snapshot: "private-snapshot"}, jsonprofile.DefaultLimits())
	if err != nil || prof.Observe([]byte(`{"lifecycle":"true"}`)) != nil {
		t.Fatal(err)
	}
	summary := prof.Summary()
	id := ""
	for _, f := range summary.Fields {
		if f.Path == `$["lifecycle"]` {
			id = f.ID
		}
	}
	if id == "" {
		t.Fatal("lifecycle field missing")
	}
	p := &questionPorts{state: "ready", page: FieldPage{Generation: 7, Source: "private-snapshot", CoverageComplete: true, Fields: summary.Fields}}
	plan := queryspec.Plan{
		Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "records",
		Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: queryspec.OpEqual, Value: json.RawMessage(`true`)}},
	}
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, _ []byte, schema map[string]any) ([]byte, error) {
		wire, _ := json.Marshal(schema)
		if strings.Contains(string(wire), `"boolean"`) {
			t.Fatal("string-only question advertised boolean values")
		}
		return queryProposal(plan), nil
	}))
	w := request(s, "POST", "/v2/questions", `{"question":"Return original things whose lifecycle is true.","scope":[{"collection":"things"}],"limits":{"rows":100,"bytes":100000}}`, nil)
	var out QuestionResult
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &out) != nil || out.Status != "answered" || p.executions != 1 {
		t.Fatal(w.Code, w.Body.String())
	}
	if got := string(p.query.Plan.Predicates[0].Value); got != `"true"` {
		t.Fatal("boolean token executed without string spelling", got, w.Body.String())
	}
}

func TestQuestionBoundsAndValidation(t *testing.T) {
	for _, tc := range []struct {
		name              string
		mutate            func(*questionPorts, *queryspec.Plan)
		body, proposal    string
		providerErr       error
		status            int
		reason            string
		calls, executions int
	}{
		{name: "good", status: 200, calls: 1, executions: 1},
		{name: "stale", mutate: func(p *questionPorts, _ *queryspec.Plan) { p.state = "stale" }, status: 409},
		{name: "generation", mutate: func(p *questionPorts, _ *queryspec.Plan) { p.page.Generation++ }, status: 409},
		{name: "wideUnfilteredCount", mutate: func(p *questionPorts, _ *queryspec.Plan) { p.page.NextPath = "next" }, status: 200, calls: 1, executions: 1},
		{name: "duplicateScope", body: `{"question":"q","scope":[{"collection":"things"},{"collection":"things"}],"limits":{"rows":1,"bytes":100}}`, status: 400},
		{name: "tenantInjection", body: `{"question":"q","tenant_id":"other"}`, status: 400},
		{name: "unknownCollection", mutate: func(_ *questionPorts, q *queryspec.Plan) { q.Collection = "outside" }, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "unknownField", mutate: func(_ *questionPorts, q *queryspec.Plan) {
			q.Predicates = []queryspec.Predicate{{Side: "left", Field: "invented", Op: "eq", Value: json.RawMessage(`1`)}}
		}, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "inventedRelation", mutate: func(_ *questionPorts, q *queryspec.Plan) { q.Relation = "invented" }, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "duplicateKey", proposal: `{"version":"collection-question-v2","status":"query","status":"abstained"}`, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "caseAlias", proposal: `{"Version":"collection-question-v2","status":"abstained","reason":"unsupported_request"}`, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "conflictingDecision", proposal: `{"version":"collection-question-v2","decision":{"status":"abstained","reason":"unsupported_request","plan":{"collection":"things","mode":"count","output":"left"}}}`, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "decisionDuplicate", proposal: `{"version":"collection-question-v2","decision":{"status":"query","status":"abstained","reason":"unsupported_request"}}`, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "sql", proposal: `{"status":"query","sql":"select *"}`, status: 200, calls: 1, reason: "invalid_proposal"},
		{name: "refusal", proposal: `{"status":"abstained","reason":"unsupported_request"}`, status: 200, calls: 1, reason: "unsupported_request"},
		{name: "providerFailure", providerErr: errors.New("secret-provider-body"), status: 200, calls: 1, reason: "provider_unavailable"},
		{name: "partial", mutate: func(p *questionPorts, _ *queryspec.Plan) { p.incomplete = true }, status: 422, calls: 1, executions: 1},
		{name: "changedCut", mutate: func(p *questionPorts, _ *queryspec.Plan) { p.fail = ErrConflict }, status: 409, calls: 1, executions: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := questionFixture(t)
			plan := queryspec.Plan{Collection: "things", Mode: "count", Output: "left"}
			if tc.mutate != nil {
				tc.mutate(p, &plan)
			}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				if tc.proposal != "" {
					return []byte(tc.proposal), tc.providerErr
				}
				return queryProposal(plan), tc.providerErr
			}))
			body := tc.body
			if body == "" {
				body = questionBody
			}
			w := request(s, "POST", "/v2/questions", body, nil)
			if w.Code != tc.status || calls != tc.calls || p.executions != tc.executions || strings.Contains(w.Body.String(), "secret-provider-body") {
				t.Fatal(w.Code, w.Body.String(), calls, p.executions)
			}
			if tc.reason != "" {
				var out QuestionResult
				json.Unmarshal(w.Body.Bytes(), &out)
				if out.Reason != tc.reason {
					t.Fatal(w.Body.String())
				}
			}
			if tc.status != 200 || tc.reason != "" {
				if strings.Contains(w.Body.String(), `"executed_queries"`) {
					t.Fatal("failed/refused answer must not publish an executed query", w.Body.String())
				}
			}
		})
	}
}

type questionExamples struct {
	calls int
	id    string
	stale bool
}

func (e *questionExamples) Examples(_ context.Context, _ jsonprofile.Collection, id string, generation int64) (ExampleResult, error) {
	e.calls++
	source := "private-snapshot"
	if e.stale {
		source = "changed"
	}
	return ExampleResult{Generation: generation, Source: source, FieldID: id, Examples: &jsonprofile.ValueExamples{JSON: []string{`"explicitly_granted_example"`}}}, nil
}
func TestQuestionExamplesRequireModelGrant(t *testing.T) {
	for _, audience := range []string{"", "caller", "model", "stale"} {
		t.Run(audience, func(t *testing.T) {
			p, id := questionFixture(t)
			examples := &questionExamples{stale: audience == "stale"}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				if strings.Contains(string(b), "explicitly_granted_example") != (audience == "model") {
					t.Error("model example grant escaped")
				}
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
			}))
			s.options.Examples = examples
			if audience != "" {
				s.options.AuthorizeExamples = func(_ *http.Request, c jsonprofile.Collection, field, got string) error {
					if c.TenantID == "tenant" && c.CollectionID == "things" && field == id && (got == audience || audience == "stale") {
						return nil
					}
					return errors.New("denied")
				}
			}
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			if audience == "stale" {
				if w.Code != 409 || calls != 0 || p.executions != 0 {
					t.Fatal(w.Code, calls, p.executions)
				}
				return
			}
			if w.Code != 200 || calls != 1 {
				t.Fatal(w.Code, w.Body.String())
			}
			if examples.calls != 0 && audience != "model" {
				t.Fatal("read ungranted examples")
			}
		})
	}
}

func TestQuestionProviderRateLimitAndMalformed(t *testing.T) {
	for _, backend := range []string{"openai", "llama_cpp"} {
		for _, code := range []int{200, 429, 500} {
			t.Run(backend+http.StatusText(code), func(t *testing.T) {
				model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(code)
					w.Write([]byte(`{"error":"private-provider-body"}`))
				}))
				defer model.Close()
				provider, err := modelwire.NewHTTPProvider(modelwire.HTTPConfig{Backend: backend, BaseURL: model.URL + "/v1", Model: "fixture", APIKey: "fixture", AllowRemote: true})
				if err != nil {
					t.Fatal(err)
				}
				p, _ := questionFixture(t)
				s := questionServer(t, p, provider)
				w := request(s, "POST", "/v2/questions", questionBody, nil)
				var out QuestionResult
				json.Unmarshal(w.Body.Bytes(), &out)
				if w.Code != 200 || out.Reason != "provider_unavailable" || p.executions != 0 || strings.Contains(w.Body.String(), "private-provider-body") {
					t.Fatal(w.Code, w.Body.String())
				}
			})
		}
	}
}

func TestQuestionExactLiteralAndNull(t *testing.T) {
	for _, op := range []string{"eq", "null", "missing"} {
		p, id := questionFixture(t)
		value := json.RawMessage(`9007199254740993`)
		if op != "eq" {
			value = json.RawMessage(`null`)
		}
		s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
			return queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left", Predicates: []queryspec.Predicate{{Side: "left", Field: id, Op: op, Value: value}}}), nil
		}))
		w := request(s, "POST", "/v2/questions", questionBody, nil)
		if w.Code != 200 || p.executions != 1 {
			t.Fatal(w.Code, w.Body.String())
		}
		got := string(p.query.Plan.Predicates[0].Value)
		if (op == "eq" && got != "9007199254740993") || (op != "eq" && got != "") {
			t.Fatal(op, got)
		}
		var out QuestionResult
		if json.Unmarshal(w.Body.Bytes(), &out) != nil || len(out.ExecutedQueries) != 1 || !reflect.DeepEqual(out.ExecutedQueries[0], p.query) {
			t.Fatal("query must retain exact integer tokens and normalized null/missing predicates", w.Body.String())
		}
	}
}

type questionMeaning struct {
	Meaning
	revision int64
}

func (m *questionMeaning) Descriptions(context.Context, string, schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	return schemacatalog.DescriptionPage{Descriptions: []schemacatalog.Description{{ID: "note", Revision: 1, Text: "meaning"}}}, nil
}
func (m *questionMeaning) Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	return schemacatalog.RelationPage{}, nil
}
func (m *questionMeaning) Description(context.Context, string, string) (schemacatalog.Description, error) {
	return schemacatalog.Description{ID: "note", Revision: m.revision}, nil
}
func TestQuestionMeaningChangeDuringModel(t *testing.T) {
	p, _ := questionFixture(t)
	m := &questionMeaning{revision: 1}
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		m.revision = 2
		return queryProposal(queryspec.Plan{Collection: "things", Mode: "count", Output: "left"}), nil
	}))
	s.options.Meaning = m
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 409 || p.executions != 0 {
		t.Fatal(w.Code, w.Body.String())
	}
}
