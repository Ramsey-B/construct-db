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

type catchingUpDiscoveryCatalog struct {
	*movingWideCatalog
	pending bool
	reads   int
}

func (c *catchingUpDiscoveryCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	if c.pending {
		c.reads++
		return Schema{State: "stale", Complete: true, Generation: c.generation, Source: "pending", CatalogSource: fmt.Sprint(c.generation)}, nil
	}
	return c.movingWideCatalog.Schema(ctx, col, after)
}

func TestDiscoveryPreparationDoesNotWaitForInference(t *testing.T) {
	base, id := wideQuestionFixture(t)
	c := &catchingUpDiscoveryCatalog{movingWideCatalog: &movingWideCatalog{wideQuestionCatalog: base, generation: 7}}
	calls := 0
	s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			c.pending = true
			return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
		}
		var meta discoveryContext
		if json.Unmarshal(b, &meta) != nil || meta.QueryMetadata == nil || meta.FieldNavigation == nil {
			t.Fatal("catch-up forced extra inference", string(b))
		}
		p, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: id, Op: "gt", Value: json.RawMessage("10")}}})
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: p}), nil
	}))
	s.catalog, s.executor = c, c
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: c.generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"Count things with zzReadings above 10","discover":true,"limits":{"rows":10,"bytes":4096}}`, nil)
	if w.Code != 200 || calls != 2 || c.executions != 1 || !c.pending || c.generation != 7 {
		t.Fatal(w.Code, w.Body.String(), calls, c.reads)
	}
}

func TestDiscoveryFieldTerms(t *testing.T) {
	if strings.Contains(discoveryWideQueryInstructions, "one decision: resolve, search, inspect, query, or abstained") {
		t.Fatal("shared prompt must not exclude offered field/description fallback actions")
	}
	for _, tc := range []struct {
		question string
		want     []string
	}{
		{"Sum insuredValue where owner_id matches another Owner_id", []string{"insuredValue", "owner_id"}},
		{"Find temperature in degrees Celsius", nil},
		{"aB cD eF gH iJ kL", nil},
		{strings.Repeat("a", 128) + "B", nil},
	} {
		if got := discoveryFieldTerms(tc.question); !reflect.DeepEqual(got, tc.want) {
			t.Fatal(tc.question, got)
		}
	}
}

func TestDiscoveryFieldPreparationIsAtomicAndBounded(t *testing.T) {
	for _, mode := range []string{"ready", "miss", "paged", "truncated", "source", "coverage", "cancelled", "too-many-terms", "paged-meaning"} {
		t.Run(mode, func(t *testing.T) {
			base, _ := wideQuestionFixture(t)
			s := questionServer(t, base.questionPorts, nil)
			s.catalog = base
			in := QuestionRequest{Question: "Find zzReadings"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			switch mode {
			case "miss":
				in.Question = "Find absentField"
			case "paged":
				base.badPage = "cursor"
			case "truncated":
				in.Question = "Find attr_values"
				for i := range base.page.Fields {
					base.page.Fields[i].Path = strings.ReplaceAll(base.page.Fields[i].Path, "attr", "attr_values")
				}
			case "source", "coverage":
				base.badPage = mode
			case "cancelled":
				cancel()
			case "too-many-terms":
				in.Question = "aB cD eF gH iJ kL"
			case "paged-meaning":
				m := &pagedMeaning{revision: 1}
				for i := 0; i < 33; i++ {
					m.notes = append(m.notes, schemacatalog.Description{ID: strings.Repeat("a", i+1), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: "field"}, Text: "other meaning"})
				}
				s.options.Meaning = m
			}
			p, err := s.prepareDiscoveryFields(ctx, "tenant", in, map[string]int64{"things": 7, "related": 7})
			if mode != "ready" {
				if p != nil || err == nil {
					t.Fatal("failed speculative pages admitted", p, err)
				}
				return
			}
			if err != nil || p.prefetchedFields == nil || len(p.fieldEvidence) != 2 || len(p.prefetchedFields.Searches) != 2 {
				t.Fatal(p, err)
			}
			if len(p.fieldEvidence[0].fields) != 0 {
				t.Fatal("unused candidate's negative page missing")
			}
			if len(p.fieldEvidence[1].fields) != 4 {
				t.Fatal("not all array-parent/child matches retained", p.fieldEvidence[1].fields)
			}
			for _, col := range p.metadata.Collections {
				if !col.FieldsPartial || len(col.Fields) > 16 {
					t.Fatal("unbounded/full-schema claim", col)
				}
			}
		})
	}
}

func TestDiscoveryPrefetchedQueryAndFallback(t *testing.T) {
	for _, mode := range []string{"answer", "first-miss", "compatible-write", "field-drift", "meaning-drift", "fallback", "forged-field", "post-execution-drift"} {
		t.Run(mode, func(t *testing.T) {
			base, field := wideQuestionFixture(t)
			c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
			meaning := &pagedMeaning{revision: 1}
			calls := 0
			drift := func() {
				c.generation++
				for i := range base.page.Fields {
					if base.page.Fields[i].ID == field {
						base.page.Fields[i].Types = map[string]int64{"string": 1}
					}
				}
			}
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				if mode == "compatible-write" {
					c.generation++
				}
				if calls == 1 && mode == "first-miss" {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Text: "miss", Limit: 20}}), nil
				}
				if calls == 1 || (calls == 2 && mode == "first-miss") {
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				}
				plan := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage("10")}}}
				if calls == 3 && mode == "fallback" {
					return queryProposal(plan), nil
				}
				var meta discoveryContext
				if json.Unmarshal(body, &meta) != nil || meta.QueryMetadata == nil || meta.FieldNavigation == nil || instructions != discoveryWideQueryInstructions {
					t.Fatal("missing combined metadata", string(body))
				}
				wire, _ := json.Marshal(schema)
				if !strings.Contains(string(wire), "select_fields") || !strings.Contains(string(wire), "query") || len(wire)+len(body)+len(instructions) > discoveryContextBytes {
					t.Fatal("fallback lost or budget bypassed")
				}
				if mode == "fallback" {
					return discoveryProposal(discoveryDecision{Action: "select_fields", Collections: []string{"things"}, FieldSearches: []QuestionFieldLookup{{Collection: "things", Text: "zzReadings"}}}), nil
				}
				if mode == "field-drift" {
					drift()
				}
				if mode == "meaning-drift" {
					meaning.revision++
				}
				if mode == "forged-field" {
					plan.Predicates[0].Field = strings.Repeat("f", 64)
				}
				raw, _ := json.Marshal(plan)
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: raw}), nil
			}))
			s.catalog, s.executor, s.options.Meaning = c, c, meaning
			if mode == "post-execution-drift" {
				s.executor = discoveryAfterExecutor{Executor: c, after: drift}
			}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, search schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if search.Text == "miss" || search.DescriptionText == "miss" || search.FieldText == "miss" {
					return schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: c.generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Count things with zzReadings value greater than 10","discover":true,"limits":{"rows":10,"bytes":4096}}`, nil)
			if strings.Contains(mode, "drift") {
				if w.Code != 409 || strings.Contains(w.Body.String(), "executed_queries") {
					t.Fatal(w.Code, w.Body.String())
				}
				return
			}
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			if mode == "forged-field" {
				if out.Status != "abstained" || base.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
				return
			}
			wantCalls := 2
			if mode == "fallback" || mode == "first-miss" {
				wantCalls = 3
			}
			if w.Code != 200 || out.Status != "answered" || calls != wantCalls || out.FieldNavigation == nil || out.FieldNavigation.Exhaustive || out.ExecutedQueries[0].Collections[0].Generation != c.generation {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}

type discoveryUnusedFieldCatalog struct {
	*movingWideCatalog
	inserted bool
}

func (c *discoveryUnusedFieldCatalog) Fields(ctx context.Context, col jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	p, err := c.movingWideCatalog.Fields(ctx, col, q)
	if err == nil && col.CollectionID == "related" && c.inserted {
		p.Fields = []jsonprofile.Field{{ID: "new", Path: `$["zzReadings"]`, Types: map[string]int64{"string": 1}}}
	}
	return p, err
}
func TestDiscoveryPrefetchChecksUnusedNegativePages(t *testing.T) {
	base, _ := wideQuestionFixture(t)
	c := &discoveryUnusedFieldCatalog{movingWideCatalog: &movingWideCatalog{wideQuestionCatalog: base, generation: 7}}
	s := questionServer(t, base.questionPorts, nil)
	s.catalog = c
	p, err := s.prepareDiscoveryFields(context.Background(), "tenant", QuestionRequest{Question: "Find zzReadings"}, map[string]int64{"things": 7, "related": 7})
	if err != nil {
		t.Fatal(err)
	}
	c.generation++
	c.inserted = true
	if err := s.checkFieldMetadata(context.Background(), "tenant", p); !errors.Is(err, errQuestionSchemaChanged) {
		t.Fatal("negative candidate evidence lost", err)
	}
}

// A complete search can have multiple candidates without preventing bounded
// field preparation. Preparing all candidates must not choose one, or discard
// negative evidence for an unused candidate.
func TestDiscoveryMultiCandidatePreparation(t *testing.T) {
	for _, mode := range []string{"answer", "compatible-write", "unused-drift", "meaning-drift", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			base, field := wideQuestionFixture(t)
			c := &discoveryUnusedFieldCatalog{movingWideCatalog: &movingWideCatalog{wideQuestionCatalog: base, generation: 7}}
			meaning := &pagedMeaning{revision: 1}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, body []byte, _ map[string]any) ([]byte, error) {
				calls++
				switch calls {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{DescriptionText: "measurement", Limit: 20}}), nil
				}
				var meta discoveryContext
				if json.Unmarshal(body, &meta) != nil || meta.QueryMetadata == nil || meta.FieldNavigation == nil || len(meta.QueryMetadata.Collections) != 2 {
					t.Fatal("multiple candidates forced extra inference or lost a candidate", string(body))
				}
				if mode == "ambiguous" {
					return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which measurement collection?"}), nil
				}
				if mode == "compatible-write" {
					c.generation++
				}
				if mode == "unused-drift" {
					c.generation++
					c.inserted = true
				}
				if mode == "meaning-drift" {
					meaning.revision++
				}
				plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage("10")}}})
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
			}))
			s.catalog, s.executor, s.options.Meaning = c, c, meaning
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "related", Generation: c.generation}, {Collection: "things", Generation: c.generation}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Count measurements with zzReadings above 10"}`, nil)
			if strings.Contains(mode, "drift") {
				if w.Code != 409 || c.executions != 0 {
					t.Fatal(w.Code, w.Body.String(), c.executions)
				}
				return
			}
			var out QuestionResult
			if json.Unmarshal(w.Body.Bytes(), &out) != nil || w.Code != 200 || calls != 2 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
			if mode == "ambiguous" {
				if out.Reason != "ambiguous_request" || c.executions != 0 {
					t.Fatal(w.Body.String(), c.executions)
				}
			} else if out.Status != "answered" || c.executions != 1 || out.ExecutedQueries[0].Collections[0].Generation != c.generation {
				t.Fatal(w.Body.String(), c.executions)
			}
		})
	}
}
