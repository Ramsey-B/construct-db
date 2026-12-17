package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type movingWideCatalog struct {
	*wideQuestionCatalog
	generation int64
}

func (c *movingWideCatalog) Schema(context.Context, jsonprofile.Collection, []After) (Schema, error) {
	return Schema{State: "ready", Complete: true, Generation: c.generation, Source: fmt.Sprint(c.generation)}, nil
}
func (c *movingWideCatalog) Fields(ctx context.Context, col jsonprofile.Collection, q FieldSearch) (FieldPage, error) {
	if q.Generation != c.generation {
		return FieldPage{}, ErrConflict
	}
	p, err := c.wideQuestionCatalog.Fields(ctx, col, q)
	p.Generation, p.Source = c.generation, fmt.Sprint(c.generation)
	return p, err
}
func (c *movingWideCatalog) Execute(ctx context.Context, col jsonprofile.Collection, q Query) (Result, error) {
	for _, v := range q.Collections {
		if v.Generation != c.generation {
			return Result{}, ErrConflict
		}
	}
	out, err := c.questionPorts.Execute(ctx, col, q)
	out.Generation, out.Source, out.Collections = c.generation, fmt.Sprint(c.generation), q.Collections
	return out, err
}

func (c *movingWideCatalog) FieldByID(_ context.Context, _ jsonprofile.Collection, generation int64, id string) (FieldPage, error) {
	if generation != c.generation {
		return FieldPage{}, ErrConflict
	}
	for _, f := range c.page.Fields {
		if f.ID == id {
			return FieldPage{Generation: generation, Source: fmt.Sprint(generation), CoverageComplete: true, Fields: []jsonprofile.Field{f}}, nil
		}
	}
	return FieldPage{}, ErrMissing
}

func TestQuestionWideCompatibleWritesKeepInferenceBudget(t *testing.T) {
	for _, paged := range []bool{false, true} {
		t.Run(fmt.Sprint(paged), func(t *testing.T) {
			base, target := wideQuestionFixture(t)
			c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
				calls++
				c.generation++ // publication during every inference, including final query
				var meta questionFieldContext
				if err := json.Unmarshal(raw, &meta); err != nil {
					t.Fatal(err)
				}
				if calls == 1 {
					text := "zzReadings"
					if paged {
						text = "attr"
					}
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: text}), nil
				}
				if paged && calls == 2 {
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "attr", AfterPath: meta.Navigation.Searches[0].NextPath}), nil
				}
				if paged {
					for _, f := range meta.Collections[0].Fields {
						if f.Path == `$["attr020"]` {
							target = f.ID
						}
					}
				}
				return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: target, Op: "gt", Value: json.RawMessage("10")}}}), nil
			}))
			s.catalog, s.executor = c, c
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			wantCalls := 2
			if paged {
				wantCalls = 3
			}
			if w.Code != 200 || out.Status != "answered" || calls != wantCalls || out.Attempts != wantCalls || len(out.ExecutedQueries) != 1 || out.ExecutedQueries[0].Collections[0].Generation != c.generation {
				t.Fatalf("%d %s calls=%d", w.Code, w.Body.String(), calls)
			}
		})
	}
}

func TestQuestionWidePageEvidenceRejectsChangedMeaning(t *testing.T) {
	for _, change := range []string{"insert-before-cursor", "empty-becomes-present", "removed", "type", "array", "numeric-range", "cursor"} {
		t.Run(change, func(t *testing.T) {
			base, _ := wideQuestionFixture(t)
			c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
			s := &Server{catalog: c, questionCache: newQuestionFieldCache()}
			in := QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}
			p, err := s.prepareQuestionMetadata(context.Background(), "tenant", in, func(jsonprofile.Collection, string) bool { return false }, true)
			if err != nil {
				t.Fatal(err)
			}
			q := QuestionFieldLookup{Collection: "things", Text: "attr"}
			if change == "empty-becomes-present" {
				q.Text = "newField"
			}
			trace := &QuestionFieldNavigation{}
			if err := s.loadQuestionFields(context.Background(), "tenant", p, q, trace, func(jsonprofile.Collection, string) bool { return false }); err != nil {
				t.Fatal(err)
			}
			c.generation++
			index := -1
			for i, f := range c.page.Fields {
				if f.Path == `$["attr000"]` {
					index = i
				}
			}
			if index < 0 {
				t.Fatal("missing test field")
			}
			switch change {
			case "insert-before-cursor":
				c.page.Fields = append(c.page.Fields, jsonprofile.Field{ID: "inserted", Path: `$["attr008a"]`, Types: map[string]int64{"string": 1}})
			case "empty-becomes-present":
				c.page.Fields = append(c.page.Fields, jsonprofile.Field{ID: "new", Path: `$["newField"]`, Types: map[string]int64{"string": 1}})
			case "removed":
				c.page.Fields = append(c.page.Fields[:index], c.page.Fields[index+1:]...)
			case "type":
				c.page.Fields[index].Types = map[string]int64{"string": 1}
			case "array":
				c.page.Fields[index].ArrayAncestors = []string{`$["a"]`}
			case "numeric-range":
				c.page.Fields[index].NumberKinds = map[string]int64{"integer_out_of_range": 1}
			case "cursor":
				c.badPage = "cursor"
			}
			sort.Slice(c.page.Fields, func(i, j int) bool { return c.page.Fields[i].Path < c.page.Fields[j].Path })
			if err := s.checkFieldMetadata(context.Background(), "tenant", p); !errors.Is(err, errQuestionSchemaChanged) {
				t.Fatalf("changed page accepted: %v", err)
			}
			if p.schemas["things"].Generation != 7 {
				t.Fatal("partial refreshed vector committed")
			}
		})
	}
}

func TestQuestionWideRefreshCancellationAndBudget(t *testing.T) {
	base, _ := wideQuestionFixture(t)
	c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
	s := &Server{catalog: c}
	p := &preparedQuestion{schemas: map[string]Schema{"things": {Generation: 7, Source: "wrong"}}, scopes: map[string]QuestionScope{"things": {Collection: "things"}}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.checkFieldMetadata(ctx, "tenant", p); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	p.fieldEvidence = make([]questionFieldEvidence, 21)
	if err := s.checkFieldMetadata(context.Background(), "tenant", p); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
}

func TestQuestionWideAuthorityRebindsCompatibleInferredRelation(t *testing.T) {
	relation := pathRelation()
	relation.State = schemacatalog.AutomaticInferredState
	relation.Inference = &schemacatalog.InferredSupport{
		Policy: "diagnostic", PolicyDigest: strings.Repeat("a", 64),
		Version: schemacatalog.FrequencyInferredRelationshipVersion,
	}
	observed := questionRelation(relation)
	current := relation
	current.Revision++
	current.Definition.Left.Generation++
	current.Definition.Right.Generation++
	current.Inference = &schemacatalog.InferredSupport{
		Policy: "diagnostic", PolicyDigest: strings.Repeat("a", 64),
		Version:     schemacatalog.FrequencyInferredRelationshipVersion,
		Measurement: schemacatalog.RelationshipMeasurement{LeftSource: strings.Repeat("b", 64)},
	}
	meaning := &dispatchMeaning{edges: []schemacatalog.DeclaredRelation{current}}
	p := &preparedQuestion{
		metadata:  QuestionContext{Relations: []QuestionRelation{observed}},
		relations: map[string]QuestionRelation{observed.ID: observed},
	}
	s := &Server{options: Options{Meaning: meaning}}
	if err := s.checkFieldAuthority(context.Background(), "tenant", p); err != nil {
		t.Fatal("compatible inferred refresh rejected", err)
	}
	if p.metadata.Relations[0].Revision != current.Revision || p.relations[observed.ID].Revision != current.Revision {
		t.Fatal("compatible inferred refresh was not rebound")
	}

	current.Revision++
	current.Bindings = []schemacatalog.RelationBinding{{
		Left:  schemacatalog.Reference{Path: []string{"different"}, Type: "string"},
		Right: schemacatalog.Reference{Path: []string{"right"}, Type: "string"},
	}}
	meaning.edges[0] = current
	if err := s.checkFieldAuthority(context.Background(), "tenant", p); !errors.Is(err, errQuestionSchemaChanged) {
		t.Fatal("changed inferred mapping did not require a fresh plan", err)
	}
}

func TestQuestionWideDescribedEvidenceAcrossWrites(t *testing.T) {
	for _, mode := range []string{"compatible", "disappears", "appears", "note-changes"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			c := &movingWideCatalog{wideQuestionCatalog: base, generation: 7}
			original := append([]jsonprofile.Field(nil), c.page.Fields...)
			if mode == "appears" {
				c.page.Fields = nil
			}
			m := &describedMeaning{notes: []schemacatalog.Description{{ID: "measurement", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "measurement"}}}
			s := &Server{catalog: c, options: Options{Meaning: m}, questionCache: newQuestionFieldCache()}
			p, err := s.prepareQuestionMetadata(context.Background(), "tenant", QuestionRequest{Scope: []QuestionScope{{Collection: "things"}}}, func(jsonprofile.Collection, string) bool { return false }, true)
			if err != nil {
				t.Fatal(err)
			}
			if err = s.loadQuestionFields(context.Background(), "tenant", p, QuestionFieldLookup{Collection: "things", DescriptionID: "measurement"}, &QuestionFieldNavigation{}, func(jsonprofile.Collection, string) bool { return false }); err != nil {
				t.Fatal(err)
			}
			c.generation++
			switch mode {
			case "disappears":
				c.page.Fields = nil
			case "appears":
				c.page.Fields = original
			case "note-changes":
				m.notes[0].Revision++
			}
			err = s.checkFieldMetadata(context.Background(), "tenant", p)
			if mode == "compatible" {
				if err != nil || p.schemas["things"].Generation != 8 {
					t.Fatal(err)
				}
			} else if !errors.Is(err, ErrConflict) || p.schemas["things"].Generation != 7 {
				t.Fatalf("stale evidence accepted: %v", err)
			}
		})
	}
}
