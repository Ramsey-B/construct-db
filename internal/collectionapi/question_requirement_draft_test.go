package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestRequirementDraftCorrectionReportsExactTreeShape(t *testing.T) {
	feedback := requirementDraftCorrection([]byte(`{"relations":["edge0","edge4","edge0"]}`), []string{"researchers", "studies", "assays"})
	for _, want := range []string{"3 collections", "exactly 2 labels", "contained 3", "repeated a relationship label", "one complete edge_alternatives entry"} {
		if !strings.Contains(feedback, want) {
			t.Fatalf("feedback missing %q: %s", want, feedback)
		}
	}
}

func TestRequirementCorrectionBodyKeepsOnlyExactScopePathCards(t *testing.T) {
	body := []byte(`{"candidate_paths":[{"collections":[{"collection":"a"},{"collection":"b"}],"edge_alternatives":[[{"id":"edge0"}]]},{"collections":[{"collection":"a"},{"collection":"b"},{"collection":"c"}],"edge_alternatives":[[{"id":"edge1"},{"id":"edge2"}]]}],"relation_overviews":[{"id":"edge9"}],"binding_sets":[[]]}`)
	got, err := requirementCorrectionBody(body, []string{"c", "a", "b"}, "retry")
	if err != nil {
		t.Fatal(err)
	}
	text := string(got)
	if strings.Contains(text, `"edge0"`) || strings.Contains(text, "relation_overviews") || strings.Contains(text, "binding_sets") ||
		!strings.Contains(text, `"edge1"`) || !strings.Contains(text, `"edge2"`) || !strings.Contains(text, `"navigation_feedback":"retry"`) {
		t.Fatal(text)
	}
}

func TestRequirementCorrectionBodyDoesNotNarrowAroundOmittedExplicitScope(t *testing.T) {
	body := []byte(`{"candidate_paths":[{"collections":[{"collection":"alerts"},{"collection":"endpoints"},{"collection":"device_groups"}],"edge_alternatives":[[{"id":"edge0"},{"id":"edge1"}]]}],"relation_overviews":[{"id":"edge2"}],"binding_sets":[[]]}`)
	got, err := requirementCorrectionBody(body, nil, "restore endpoint role")
	if err != nil {
		t.Fatal(err)
	}
	text := string(got)
	for _, want := range []string{"candidate_paths", "alerts", "endpoints", "device_groups", "relation_overviews", "binding_sets", "restore endpoint role"} {
		if !strings.Contains(text, want) {
			t.Fatalf("wider correction evidence lost %q: %s", want, text)
		}
	}
}

func TestRequirementDraftReferencesAreSideBoundAndLiteralsUntouched(t *testing.T) {
	f := jsonprofile.Field{ID: "a-id", Path: `$["id"]`}
	r := questionRelation(pathRelation())
	r.ID, r.Definition.Left.Collection, r.Definition.Right.Collection = "stable-edge", "a", "b"
	d := &requirementDraft{
		fields: map[string]map[string]jsonprofile.Field{
			"a": {f.Path: f},
			"b": {`$["owner"]`: {ID: "b-owner", Path: `$["owner"]`}},
		},
		relations: map[string]QuestionRelation{"edge0": r},
	}
	for _, mode := range []string{"valid", "missing-root", "bare-top-level-key", "wrong-side", "invented", "stable-id-bypass", "unknown-edge", "unselected-side", "unused-scope", "redundant-edge", "wrong-sum-side", "wrong-group-side", "unknown-or", "duplicate-key"} {
		t.Run(mode, func(t *testing.T) {
			p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "a", Mode: "count", Relations: []string{"edge0"},
				Predicates: []queryspec.Predicate{{Side: "a", Field: f.Path, Op: "eq", Value: json.RawMessage(`"$[\"id\"]"`)}},
				AnyOf:      []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "b", Field: `$["owner"]`, Op: "eq", Value: json.RawMessage(`"edge0"`)}}}}}
			scope := []string{"a", "b"}
			switch mode {
			case "missing-root":
				p.Predicates[0].Field = `["id"]`
			case "bare-top-level-key":
				p.Predicates[0].Field = "id"
			case "wrong-side":
				p.Predicates[0].Side = "b"
			case "invented":
				p.Predicates[0].Field = "invented"
			case "stable-id-bypass":
				p.Predicates[0].Field = f.ID
			case "unknown-edge":
				p.Relations[0] = r.ID
			case "unselected-side":
				scope = []string{"a"}
			case "unused-scope":
				p.Relations = nil
			case "redundant-edge":
				p.Relations = append(p.Relations, "edge0")
			case "wrong-sum-side":
				p.SumField = `$["owner"]`
			case "wrong-group-side":
				p.GroupBy = []string{`$["owner"]`}
			case "unknown-or":
				p.AnyOf[0].Predicates[0].Field = f.Path
			}
			raw, _ := json.Marshal(p)
			if mode == "duplicate-key" {
				raw = append([]byte(`{"mode":"sum",`), raw[1:]...)
			}
			out, err := d.expand(raw, scope)
			if mode != "valid" && mode != "missing-root" && mode != "bare-top-level-key" {
				if err == nil {
					t.Fatal("invalid draft expanded", string(out))
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := queryspec.Decode(out)
			if err != nil || got.Predicates[0].Field != "a-id" || got.AnyOf[0].Predicates[0].Field != "b-owner" || got.Relations[0] != r.ID ||
				string(got.Predicates[0].Value) != string(p.Predicates[0].Value) || string(got.AnyOf[0].Predicates[0].Value) != `"edge0"` {
				t.Fatal(string(out), err)
			}
		})
	}
}

func TestRequirementDraftBareNestedLeafRequiresUniqueDisplayedPath(t *testing.T) {
	role := jsonprofile.Field{ID: "nested-role", Path: `$["samples"][]["role"]`}
	d := &requirementDraft{fields: map[string]map[string]jsonprofile.Field{
		"studies": {role.Path: role},
	}}
	plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "studies", Output: "studies", Mode: "records",
		Predicates: []queryspec.Predicate{{Side: "studies", Field: "role", Op: "eq", Value: json.RawMessage(`"control"`)}}}
	raw, _ := json.Marshal(plan)
	expanded, err := d.expand(raw, []string{"studies"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := queryspec.Decode(expanded)
	if err != nil || got.Predicates[0].Field != role.ID {
		t.Fatal(string(expanded), err)
	}

	other := jsonprofile.Field{ID: "other-role", Path: `$["reviewers"][]["role"]`}
	d.fields["studies"][other.Path] = other
	if expanded, err = d.expand(raw, []string{"studies"}); err == nil {
		t.Fatal("ambiguous bare nested leaf expanded", string(expanded))
	}
}

func TestRequirementDraftRejectsOmittedExplicitCollectionRole(t *testing.T) {
	r := questionRelation(pathRelation())
	r.ID, r.Definition.Left.Collection, r.Definition.Right.Collection = "alert-group", "alerts", "device_groups"
	d := &requirementDraft{
		question: "Sum alert score for alerts connected to endpoints that are members of a device group where active is true.",
		fields: map[string]map[string]jsonprofile.Field{
			"alerts":        {},
			"endpoints":     {},
			"device_groups": {},
		},
		relations: map[string]QuestionRelation{"edge0": r},
	}
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "alerts", Output: "alerts", Mode: "sum", Relations: []string{"edge0"}}
	raw, _ := json.Marshal(p)
	if out, err := d.expand(raw, []string{"alerts", "device_groups"}); err == nil {
		t.Fatal("explicit endpoint role was omitted", string(out))
	}
	if missing := d.missingExplicitCollections([]string{"alerts", "device_groups"}); !reflect.DeepEqual(missing, []string{"endpoints"}) {
		t.Fatal("wrong explicit missing scope", missing)
	}
	if got := explicitQuestionCollectionIDs("Count enabled identities grouped by department.", []string{"identities", "device_groups"}); !reflect.DeepEqual(got, []string{"identities"}) {
		t.Fatal("grouping verb was mistaken for a collection role", got)
	}
}

func TestExplicitQuestionOutputCollectionIsNarrow(t *testing.T) {
	for _, tc := range []struct {
		question string
		selected []string
		want     string
		ok       bool
	}{
		{"Which active customers have an open order connected to a shipment?", []string{"customers", "orders", "shipments"}, "customers", true},
		{"How many identity records are there?", []string{"identities"}, "identities", true},
		{"Return original assays connected to a study.", []string{"assays", "studies"}, "assays", true},
		{"Sum assay value for assays using an instrument.", []string{"assays", "instruments"}, "assays", true},
		{"Which Intune devices have software?", []string{"intune_devices", "crowdstrike_devices", "software"}, "intune_devices", true},
		{"Which devices have software?", []string{"intune_devices", "crowdstrike_devices", "software"}, "", false},
		{"Which enabled editor application entries map to a package identity dictionary?", []string{"semantic_software", "semantic_dictionary"}, "", false},
		{"How many retained research samples resolve to an experimental cohort?", []string{"lab_samples", "lab_cohorts"}, "lab_samples", true},
		{"Which managed endpoints are associated with a fleet group?", []string{"semantic_devices", "semantic_groups"}, "", false},
		{"Tell me about customers and orders.", []string{"customers", "orders"}, "", false},
	} {
		got, ok := explicitQuestionOutputCollection(tc.question, tc.selected)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("%q: got (%q,%v), want (%q,%v)", tc.question, got, ok, tc.want, tc.ok)
		}
	}
}

func TestRequirementDraftRejectsExplicitWrongOutputEntity(t *testing.T) {
	r := questionRelation(pathRelation())
	r.ID, r.Definition.Left.Collection, r.Definition.Right.Collection = "stable-edge", "customers", "shipments"
	d := &requirementDraft{
		question: "Which active customers have a shipment?",
		fields: map[string]map[string]jsonprofile.Field{
			"customers": {}, "shipments": {},
		},
		relations: map[string]QuestionRelation{"edge0": r},
	}
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "shipments", Output: "shipments", Mode: "records", Relations: []string{"edge0"}}
	raw, _ := json.Marshal(p)
	if out, err := d.expand(raw, []string{"customers", "shipments"}); err == nil {
		t.Fatal("explicitly wrong output entity expanded", string(out))
	}
	p.Collection, p.Output = "customers", "customers"
	raw, _ = json.Marshal(p)
	if _, err := d.expand(raw, []string{"customers", "shipments"}); err != nil {
		t.Fatal("requested output entity rejected", err)
	}
}

func TestRequirementDraftHydrationChecksContracts(t *testing.T) {
	for _, mode := range []string{"compatible-counts", "type", "array", "exactness"} {
		t.Run(mode, func(t *testing.T) {
			ports, id := questionFixture(t)
			s := questionServer(t, ports, nil)
			n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"things"}})
			if err := n.stage(context.Background(), s, "tenant", map[string]int64{"things": 7}); err != nil {
				t.Fatal(err)
			}
			d := &requirementDraft{fields: map[string]map[string]jsonprofile.Field{"things": {}}, relations: map[string]QuestionRelation{}}
			for _, f := range ports.page.Fields {
				d.fields["things"][f.Path] = f
			}
			// Deep-copy the changed publication, leaving observed contracts immutable.
			b, _ := json.Marshal(ports.page)
			ports.page = FieldPage{}
			_ = json.Unmarshal(b, &ports.page)
			for i := range ports.page.Fields {
				f := &ports.page.Fields[i]
				if f.ID != id {
					continue
				}
				switch mode {
				case "compatible-counts":
					f.Types["number"]++
					f.NumberKinds["int64"]++
				case "type":
					f.Types = map[string]int64{"string": 1}
				case "array":
					f.ArrayAncestors = []string{`$["items"]`}
				case "exactness":
					f.Types["string"] = 1
				}
			}
			raw, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count",
				Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "eq", Value: json.RawMessage(`9007199254740993`)}}})
			_, err := d.hydrate(context.Background(), s, "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}, raw)
			if mode == "compatible-counts" && err != nil || mode != "compatible-counts" && !errors.Is(err, errQuestionSchemaChanged) {
				t.Fatal(mode, err)
			}
		})
	}
}

func TestRequirementDraftHTTPUsesExactValidatorWithoutAnotherPlanner(t *testing.T) {
	for _, mode := range []string{"answer", "unknown-field", "revoked-note"} {
		t.Run(mode, func(t *testing.T) {
			ports, id := questionFixture(t)
			meaning := &pagedMeaning{revision: 1}
			calls := 0
			s := questionServer(t, ports, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				wire, _ := json.Marshal(schema)
				maxCalls := 1
				if mode == "unknown-field" {
					maxCalls = 1 + maxRequirementPlanCorrections
				}
				if calls > maxCalls || !strings.Contains(instructions, "draft the exact query together") || !strings.Contains(string(wire), `"query"`) ||
					len(body)+len(instructions)+len(wire) > discoveryContextBytes {
					t.Fatal("not a bounded single-call draft", calls, len(body), len(instructions), len(wire))
				}
				if calls == 2 && !strings.Contains(string(body), `"navigation_feedback":"The previous query proposal was rejected as invalid_proposal before execution.`) {
					t.Fatal("missing bounded pre-execution correction feedback", string(body))
				}
				path := `$["n"]`
				if mode == "unknown-field" {
					path = `$["invented"]`
				}
				if mode == "revoked-note" {
					meaning.revision++
				}
				p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count",
					Predicates: []queryspec.Predicate{{Side: "things", Field: path, Op: "eq", Value: json.RawMessage(`9007199254740993`)}}}
				raw, _ := json.Marshal(p)
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
			}))
			s.options.Meaning = meaning
			s.options.IntentPlanner = proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				t.Fatal("literal retrieval unnecessarily invoked intent model")
				return nil, nil
			})
			s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
				return schemacatalog.NavigationPage{Coverage: "published_schemas_only", Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}}}, nil
			})
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				t.Fatal("unneeded collection hydration")
				return schemacatalog.CollectionPage{}, nil
			})
			body := `{"question":"How many things have n equal to 9007199254740993?","discover":true,"limits":{"rows":100,"bytes":100000}}`
			w := request(s, "POST", "/v2/questions", body, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			if mode != "answer" {
				wantCalls := 1
				if mode == "unknown-field" {
					wantCalls = 1 + maxRequirementPlanCorrections
				}
				if calls != wantCalls || ports.executions != 0 || out.Status == "answered" {
					t.Fatal(mode, w.Code, w.Body.String())
				}
				return
			}
			if w.Code != 200 || out.Status != "answered" || ports.executions != 1 || out.Attempts != 1 || !out.Discovery.CombinedPlanning ||
				!reflect.DeepEqual(out.ExecutedQueries[0].Plan.Predicates[0].Field, id) {
				t.Fatal(w.Code, w.Body.String(), ports.executions)
			}
		})
	}
}

func TestRequirementDraftLiteralMissFallsBackToIntent(t *testing.T) {
	ports, _ := questionFixture(t)
	intents, drafts := 0, 0
	s := questionServer(t, ports, proposalFunc(func(_ context.Context, instructions string, _ []byte, _ map[string]any) ([]byte, error) {
		drafts++
		if instructions != requirementDraftInstructions {
			t.Fatal("fallback lost draft capability")
		}
		p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}
		raw, _ := json.Marshal(p)
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.IntentPlanner = proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		intents++
		raw, _ := json.Marshal(retrievalIntentEnvelope{Version: retrievalIntentVersion, Intent: RetrievalIntent{RequiredEntities: []string{"objects"}}})
		return raw, nil
	})
	s.options.Navigation = navigationReaderFunc(func(_ context.Context, _ string, q schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		page := schemacatalog.NavigationPage{Coverage: "published_schemas_only"}
		if reflect.DeepEqual(q.Terms, []string{"object"}) {
			page.Cards = []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}}
		} else if !reflect.DeepEqual(q.Terms, []string{"thing"}) {
			t.Fatal("unexpected retrieval", q)
		}
		return page, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Fatal("fallback lost indexed navigation")
		return schemacatalog.CollectionPage{}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	if w.Code != 200 || out.Status != "answered" || out.Attempts != 2 || intents != 1 || drafts != 1 || ports.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), intents, drafts, ports.executions)
	}
}

func TestRequirementDraftRejectedPlanGetsOneBoundedCorrection(t *testing.T) {
	ports, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, ports, proposalFunc(func(_ context.Context, instructions string, body []byte, _ map[string]any) ([]byte, error) {
		calls++
		if instructions != requirementDraftInstructions {
			t.Fatal("correction left bounded draft path")
		}
		if calls == 1 && strings.Contains(string(body), `"navigation_feedback":"The previous`) {
			t.Fatal("first draft unexpectedly had correction feedback")
		}
		if calls == 2 && (!strings.Contains(string(body), `"navigation_feedback":"The previous query proposal was rejected as unsupported_request`) ||
			!strings.Contains(string(body), `every and only restriction explicitly requested`)) {
			t.Fatal("bounded correction feedback missing", string(body))
		}
		plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}
		raw, _ := json.Marshal(plan)
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.IntentPlanner = proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		t.Fatal("literal retrieval unnecessarily invoked intent model")
		return nil, nil
	})
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		return schemacatalog.NavigationPage{Coverage: "published_schemas_only", Cards: []schemacatalog.CollectionCard{{Collection: "things", Generation: 7}}}, nil
	})
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		t.Fatal("correction performed unneeded collection hydration")
		return schemacatalog.CollectionPage{}, nil
	})
	s.executor = &schemaChangingExecutor{questionPorts: ports, failure: ErrUnsupported}
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	var out QuestionResult
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	if w.Code != 200 || out.Status != "answered" || out.Attempts != 2 || calls != 2 || ports.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls, ports.executions)
	}
}

type draftHydrationMeaning struct {
	pagedMeaning
	edge schemacatalog.DeclaredRelation
}

func (m *draftHydrationMeaning) Relations(context.Context, string, schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	// Irrelevant high degree must not block a chosen exact edge.
	return schemacatalog.RelationPage{NextID: "unrelated-edges-remain"}, nil
}

func (m *draftHydrationMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	if id != m.edge.ID {
		return schemacatalog.DeclaredRelation{}, ErrMissing
	}
	return m.edge, nil
}

func TestRequirementDraftHydrationRejectsRevokedOrReboundEdges(t *testing.T) {
	for _, mode := range []string{"unchanged", "revoked", "revision", "array-binding"} {
		t.Run(mode, func(t *testing.T) {
			ports, _ := questionFixture(t)
			s := questionServer(t, ports, nil)
			edge := pathRelation()
			m := &draftHydrationMeaning{pagedMeaning: pagedMeaning{revision: 1}, edge: edge}
			// The observed binding remains immutable when the stored one changes.
			d := &requirementDraft{fields: map[string]map[string]jsonprofile.Field{"things": {}, "related": {}},
				relations: map[string]QuestionRelation{"edge0": questionRelation(edge)}}
			b, _ := json.Marshal(edge)
			m.edge = schemacatalog.DeclaredRelation{}
			_ = json.Unmarshal(b, &m.edge)
			switch mode {
			case "revoked":
				m.edge.State = "revoked"
			case "revision":
				m.edge.Revision++
			case "array-binding":
				m.edge.Bindings[0].Left.ArrayPaths = [][]string{{"members"}}
			}
			s.options.Meaning = m
			raw, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Relations: []string{edge.ID}})
			_, err := d.hydrate(context.Background(), s, "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}, {Collection: "related"}}}, raw)
			if mode == "unchanged" && err != nil || mode != "unchanged" && !errors.Is(err, ErrConflict) {
				t.Fatal(mode, err)
			}
			if ports.executions != 0 {
				t.Fatal("hydration executed data")
			}
		})
	}
}

func TestRequirementDraftBindingTablePreservesAllEdges(t *testing.T) {
	bindings := pathRelation().Bindings
	edges := []discoveryInspectionEdge{
		{ID: "edge0", Left: "a", Right: "b", Bindings: bindings},
		{ID: "edge1", Left: "a", Right: "c", Bindings: bindings},
	}
	raw, _ := json.Marshal(map[string]any{"relation_overviews": edges, "question": "untrusted binding_set: 99"})
	compact := compactRequirementDraftBody(raw)
	var out struct {
		Question string
		Sets     []json.RawMessage            `json:"binding_sets"`
		Edges    []map[string]json.RawMessage `json:"relation_overviews"`
	}
	if json.Unmarshal(compact, &out) != nil || len(out.Sets) != 1 || len(out.Edges) != 2 || out.Question != "untrusted binding_set: 99" {
		t.Fatal(string(compact))
	}
	for i, edge := range out.Edges {
		var index int
		if json.Unmarshal(edge["binding_set"], &index) != nil || index != 0 || edge["bindings"] != nil {
			t.Fatal(string(compact))
		}
		delete(edge, "binding_set")
		edge["bindings"] = out.Sets[index]
		b, _ := json.Marshal(edge)
		var got discoveryInspectionEdge
		_ = json.Unmarshal(b, &got)
		if !reflect.DeepEqual(got, edges[i]) {
			t.Fatal(got, edges[i])
		}
	}
}

func TestRequirementDraftFieldTablePreservesFullContracts(t *testing.T) {
	common := []requirementField{
		{Path: `$["reference"]`, Types: []string{"string"}, Formats: []string{"uuid"}},
		{Path: `$["amount"]`, Types: []string{"number"}, ExactInt64: true},
		{Path: `$["members"][]["id"]`, Types: []string{"string"}, Arrays: []string{`$["members"]`}},
	}
	groups := []map[string]any{}
	for i := 0; i < 10; i++ {
		fields := append([]requirementField(nil), common...)
		// Same path, different types must NOT acquire the same definition.
		if i == 0 {
			fields[0].Types = []string{"number"}
		}
		groups = append(groups, map[string]any{"collections": []string{fmt.Sprint(i)}, "fields": fields, "more_fields": i == 0})
	}
	raw, _ := json.Marshal(map[string]any{"schema_groups": groups})
	compact := compactRequirementDraftBody(raw)
	var out struct {
		Definitions []requirementField `json:"field_definitions"`
		Groups      []struct {
			Collections []string `json:"collections"`
			Refs        []int    `json:"field_refs"`
			More        bool     `json:"more_fields"`
		} `json:"schema_groups"`
	}
	if json.Unmarshal(compact, &out) != nil || len(out.Definitions) != 4 || len(out.Groups) != 10 || len(compact) >= len(raw) {
		t.Fatal("no lossless sharing", string(compact))
	}
	for i, group := range out.Groups {
		got := []requirementField{}
		for _, ref := range group.Refs {
			got = append(got, out.Definitions[ref])
		}
		if !reflect.DeepEqual(got, groups[i]["fields"]) || group.More != (i == 0) || !reflect.DeepEqual(group.Collections, []string{fmt.Sprint(i)}) {
			t.Fatal("field factoring changed semantics or population", i, got)
		}
	}
}

func TestRequirementDraftRetainsScopedPlannerForUnresolvedFieldMeaning(t *testing.T) {
	for _, mode := range []string{"collection-note", "field-note", "partial-notes"} {
		t.Run(mode, func(t *testing.T) {
			ports, id := questionFixture(t)
			s := questionServer(t, ports, nil)
			n := newRequirementNavigation(&RetrievalIntent{RequiredEntities: []string{"things"}})
			known := map[string]int64{"things": 7}
			if err := n.stage(context.Background(), s, "tenant", known); err != nil {
				t.Fatal(err)
			}
			o := n.Overviews["things"]
			note := QuestionDescription{ID: "meaning", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}}, Text: "Caller meaning"}
			if mode == "field-note" {
				note.Scope.Field = id
			}
			o.Descriptions = []QuestionDescription{note}
			o.MoreDescriptions = mode == "partial-notes"
			n.Overviews["things"] = o
			body, _ := n.wire(discoveryContext{}, known, discoverySchema(known, nil, nil))
			draft, _ := n.draft(body, discoveryContext{}, known, nil)
			if (draft != nil) != (mode == "collection-note") {
				t.Fatal("field meaning bypassed", mode)
			}
		})
	}
}
