package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type movingQuestionPorts struct {
	*questionPorts
	reads int
	race  bool
}

type movingRelationMeaning struct {
	Meaning
	relation schemacatalog.DeclaredRelation
	err      error
}

func (m movingRelationMeaning) Relation(context.Context, string, string) (schemacatalog.DeclaredRelation, error) {
	return m.relation, m.err
}

func TestAutomaticRelationshipMovementTriggersBoundedReplan(t *testing.T) {
	for _, tc := range []struct {
		name   string
		origin string
		found  schemacatalog.DeclaredRelation
		err    error
		want   error
	}{
		{name: "inferred missing", origin: schemacatalog.AutomaticInferredState, err: ErrMissing, want: errQuestionSchemaChanged},
		{name: "inferred revision", origin: schemacatalog.AutomaticInferredState, found: schemacatalog.DeclaredRelation{State: schemacatalog.AutomaticInferredState, Revision: 2}, want: errQuestionSchemaChanged},
		{name: "manual missing", err: ErrMissing, want: ErrMissing},
		{name: "manual revision", found: schemacatalog.DeclaredRelation{State: "approved", Revision: 2}, want: ErrConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{options: Options{Meaning: movingRelationMeaning{relation: tc.found, err: tc.err}}}
			prepared := &preparedQuestion{relations: map[string]QuestionRelation{"edge": {ID: "edge", Revision: 1, Origin: tc.origin}}}
			_, _, err := s.executeCompatibleQuestion(context.Background(), "tenant", prepared, Query{Plan: queryspec.Plan{Relations: []string{"edge"}}}, func() error { return nil })
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if tc.origin == "" && errors.Is(err, errQuestionSchemaChanged) {
				t.Fatal("manual authority change became retryable schema drift")
			}
		})
	}
}

func (p *movingQuestionPorts) Schema(context.Context, jsonprofile.Collection, []After) (Schema, error) {
	return Schema{State: "ready", Complete: true, Generation: p.page.Generation, Source: p.page.Source}, nil
}
func (p *movingQuestionPorts) Fields(context.Context, jsonprofile.Collection, FieldSearch) (FieldPage, error) {
	p.reads++
	return p.page, nil
}
func (p *movingQuestionPorts) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	if p.race {
		p.race = false
		p.page.Generation++
		p.page.Source = "publication-race"
		return Result{}, ErrConflict
	}
	if q.Generation != p.page.Generation {
		return Result{}, ErrConflict
	}
	return p.questionPorts.Execute(ctx, c, q)
}

func TestQuestionCompatiblePublication(t *testing.T) {
	for _, change := range []string{"statistics", "unused-field", "type", "path", "array", "publication-race"} {
		t.Run(change, func(t *testing.T) {
			base, id := questionFixture(t)
			p := &movingQuestionPorts{questionPorts: base}
			calls := 0
			model := proposalFunc(func(_ context.Context, _ string, _ []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls > 1 {
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"insufficient_context"}}`), nil
				}
				p.page.Generation++
				p.page.Source = "new-data"
				for i := range p.page.Fields {
					f := &p.page.Fields[i]
					if f.ID == id {
						switch change {
						case "statistics":
							f.Types = map[string]int64{"number": 900, "null": 10}
							f.NumberKinds = map[string]int64{"int64": 900}
							f.Documents = 1000
						case "type":
							f.Types = map[string]int64{"string": 1}
						case "path":
							f.Path = `$["different"]`
						case "array":
							f.ArrayAncestors = []string{`$["a"]`}
						}
					} else if change == "unused-field" {
						f.Types = map[string]int64{"boolean": 1}
					}
				}
				p.race = change == "publication-race"
				return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
			})
			s, err := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Planner: model})
			if err != nil {
				t.Fatal(err)
			}
			var in QuestionRequest
			if err := json.Unmarshal([]byte(questionBody), &in); err != nil {
				t.Fatal(err)
			}
			out, err := s.answer(context.Background(), "tenant", in, func(jsonprofile.Collection, string) bool { return false })
			if err != nil {
				t.Fatal(err)
			}
			if change == "type" || change == "path" || change == "array" {
				if out.Status != "abstained" || calls != 2 || out.Attempts != 2 || p.executions != 0 {
					t.Fatalf("drift was not replanned safely: %+v calls=%d executions=%d", out, calls, p.executions)
				}
			} else if out.Status != "answered" || calls != 1 || p.executions != 1 || out.ExecutedQueries[0].Generation != p.page.Generation {
				t.Fatalf("compatible write wasted inference or failed: %+v calls=%d", out, calls)
			}
		})
	}
}

func TestQuestionInvalidProposalGetsOneBoundedCorrection(t *testing.T) {
	ports, _ := questionFixture(t)
	calls := 0
	planner := proposalFunc(func(_ context.Context, instructions string, _ []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return queryProposal(queryspec.Plan{
				Collection: "things", Output: "left", Mode: "count",
				Predicates: []queryspec.Predicate{{Side: "left", Field: "invented", Op: queryspec.OpNotEqual, Value: json.RawMessage("null")}},
			}), nil
		}
		if !strings.Contains(instructions, "CORRECTION AFTER REJECTED, UNEXECUTED PLAN") ||
			!strings.Contains(instructions, "do not invent IS NULL, IS NOT NULL") {
			t.Fatal("bounded correction did not explain the rejected semantics")
		}
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
	})
	server := questionServer(t, ports, planner)
	var in QuestionRequest
	if err := json.Unmarshal([]byte(questionBody), &in); err != nil {
		t.Fatal(err)
	}
	out, err := server.answerWithInvalidProposalCorrection(context.Background(), "tenant", in, func(jsonprofile.Collection, string) bool { return false }, 2)
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != "answered" || out.Result == nil || out.Result.Count != 42 || out.Attempts != 2 || calls != 2 || ports.executions != 1 {
		t.Fatalf("invalid proposal was not corrected exactly once: out=%+v calls=%d executions=%d", out, calls, ports.executions)
	}
}

func TestQuestionCacheBoundsIsolationAndExpiry(t *testing.T) {
	c := newQuestionFieldCache()
	now := time.Now()
	c.now = func() time.Time { return now }
	base, _ := questionFixture(t)
	k := questionCacheKey{Collection: jsonprofile.Collection{TenantID: "a", CollectionID: "things"}, Search: FieldSearch{Generation: 7, Limit: 64}}
	c.put(k, base.page)
	page, ok := c.get(k)
	if !ok {
		t.Fatal("cache miss")
	}
	for _, f := range page.Fields {
		if f.Examples != nil {
			t.Fatal("example leaked into cache")
		}
	}
	page.Fields[0].Path = "mutated"
	page, _ = c.get(k)
	if page.Fields[0].Path == "mutated" {
		t.Fatal("cache aliased")
	}
	other := k
	other.Collection.TenantID = "b"
	if _, ok := c.get(other); ok {
		t.Fatal("cross-tenant hit")
	}
	other = k
	other.Search.Generation++
	if _, ok := c.get(other); ok {
		t.Fatal("cross-generation hit")
	}
	other = k
	other.Search.Text = "filter"
	if _, ok := c.get(other); ok {
		t.Fatal("cross-filter hit")
	}
	now = now.Add(questionCacheTTL)
	if _, ok := c.get(k); ok {
		t.Fatal("expired hit")
	}
	for i := 0; i < questionCacheEntries+10; i++ {
		other = k
		other.Collection.TenantID = fmt.Sprint(i)
		c.put(other, base.page)
	}
	if len(c.entries) != questionCacheEntries || c.bytes > questionCacheBytes {
		t.Fatal("entry budget")
	}
	stats := (&Server{questionCache: c}).QuestionCacheStats()
	if stats.Hits != 2 || stats.Misses != 4 || stats.Expirations != 1 || stats.Evictions != 10 || stats.Entries != questionCacheEntries || stats.Bytes != c.bytes {
		t.Fatalf("cache accounting: %+v", stats)
	}
	large := base.page
	large.Fields = []jsonprofile.Field{{ID: "x", Path: strings.Repeat("a", 1<<20)}}
	for i := 0; i < 20; i++ {
		other = k
		other.Collection.TenantID = fmt.Sprint(i)
		c.put(other, large)
	}
	if c.bytes > questionCacheBytes || len(c.entries) >= 20 {
		t.Fatal("byte budget")
	}
}

func TestQuestionCacheReadReuseAndCancellation(t *testing.T) {
	base, _ := questionFixture(t)
	p := &movingQuestionPorts{questionPorts: base}
	s := &Server{catalog: p, questionCache: newQuestionFieldCache()}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "things"}
	search := FieldSearch{Generation: 7, Limit: 64}
	for i := 0; i < 20; i++ {
		if _, err := s.questionFields(context.Background(), c, search); err != nil {
			t.Fatal(err)
		}
	}
	if p.reads != 1 {
		t.Fatalf("reads=%d", p.reads)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.questionFields(ctx, c, search); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.questionFields(context.Background(), c, search); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	stats := s.QuestionCacheStats()
	if stats.Hits != 39 || stats.Misses != 1 || stats.Entries != 1 || stats.Bytes < 1 {
		t.Fatalf("concurrent cache accounting: %+v", stats)
	}
	if got := (&Server{}).QuestionCacheStats(); got != (QuestionCacheStats{}) {
		t.Fatal("absent cache should have empty counters")
	}
}

func TestQuestionReferencesAllExecutableInputs(t *testing.T) {
	p := queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "a", Output: "b", Relations: []string{"ab", "bc"}, Mode: "sum", SumField: "amount", GroupBy: []string{"group"}, Predicates: []queryspec.Predicate{{Side: "a", Field: "flag"}}, AnyOf: []queryspec.FilterBranch{{Predicates: []queryspec.Predicate{{Side: "c", Field: "alternative"}}}}}
	prepared := &preparedQuestion{relations: map[string]QuestionRelation{
		"ab": {Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "a"}, Right: schemacatalog.RelationEndpoint{Collection: "b"}, Pairs: []schemacatalog.RelationPair{{Left: "account", Right: "account"}, {Left: "id", Right: "owner"}}}},
		"bc": {Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "b"}, Right: schemacatalog.RelationEndpoint{Collection: "c"}, Pairs: []schemacatalog.RelationPair{{LeftTransform: &schemacatalog.KeyTransform{Fields: []string{"vendor", "product"}}, Right: "key"}}}},
	}}
	want := map[string]map[string]bool{"a": {"account": true, "id": true, "flag": true}, "b": {"account": true, "owner": true, "vendor": true, "product": true, "amount": true, "group": true}, "c": {"key": true, "alternative": true}}
	if got := questionReferences(p, prepared); !reflect.DeepEqual(got, want) {
		t.Fatalf("references: %v", got)
	}
}

func TestQuestionStructuralRetryIsBounded(t *testing.T) {
	base, id := questionFixture(t)
	p := &movingQuestionPorts{questionPorts: base}
	calls := 0
	model := proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		p.page.Generation++
		p.page.Source = fmt.Sprint(calls)
		for i := range p.page.Fields {
			if p.page.Fields[i].ID == id {
				p.page.Fields[i].Path = fmt.Sprint(calls)
			}
		}
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "sum", SumField: id}), nil
	})
	s, err := NewWithOptions(p, p, p, func(*http.Request) (string, error) { return "tenant", nil }, Options{Planner: model})
	if err != nil {
		t.Fatal(err)
	}
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 409 || calls != 2 || p.executions != 0 || strings.Contains(w.Body.String(), "executed_queries") {
		t.Fatalf("unbounded or unsafe retry: %d %d %s", w.Code, calls, w.Body.String())
	}
}

func TestQuestionCachedPagesStillCheckFreshHeaders(t *testing.T) {
	p, _ := questionFixture(t)
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
	}))
	if w := request(s, "POST", "/v2/questions", questionBody, nil); w.Code != 200 {
		t.Fatal(w.Code)
	}
	p.state = "stale"
	if w := request(s, "POST", "/v2/questions", questionBody, nil); w.Code != 409 || p.executions != 1 {
		t.Fatalf("cached metadata bypassed readiness: %d", w.Code)
	}
}
