package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type pagedMeaning struct {
	describedMeaning
	revision   int64
	mutatePage bool
}

type descriptionMutationExecutor struct {
	Executor
	meaning *pagedMeaning
}

func (e descriptionMutationExecutor) Execute(ctx context.Context, c jsonprofile.Collection, q Query) (Result, error) {
	out, err := e.Executor.Execute(ctx, c, q)
	e.meaning.revision++ // insertion of a previously unseen note after execution
	return out, err
}

func TestQuestionDescriptionInsertionAfterExecution(t *testing.T) {
	p, _ := questionFixture(t)
	m := &pagedMeaning{revision: 0}
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"}), nil
	}))
	s.options.Meaning = m
	s.executor = descriptionMutationExecutor{Executor: p, meaning: m}
	w := request(s, "POST", "/v2/questions", questionBody, nil)
	if w.Code != 409 || p.executions != 1 || strings.Contains(w.Body.String(), "executed_queries") {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestDiscoveryDescriptionSearchHandoff(t *testing.T) {
	for _, mode := range []string{"answer", "unselected", "cursor", "newNote", "afterExecution"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			p := &describedCatalog{wideQuestionCatalog: base}
			m := &pagedMeaning{revision: 49}
			for i := 0; i < 48; i++ {
				m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("a%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: base.page.Fields[i].ID}, Text: "Archival attribute."})
			}
			m.notes = append(m.notes, schemacatalog.Description{ID: "temperature", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature in degrees."})
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return []byte(`{"version":"collection-discovery-v1","decision":{"action":"search","search":{"text":"things","field_text":"","after_collection":"","limit":20}}}`), nil
				}
				if calls == 2 {
					wire, _ := json.Marshal(schema)
					if !strings.Contains(string(wire), "select_descriptions") {
						t.Fatal("handoff not offered")
					}
					q := QuestionDescriptionLookup{Collection: "things", Text: "temperature"}
					if mode == "unselected" {
						q.Collection = "other"
					}
					if mode == "cursor" {
						q.AfterID = "a010"
					}
					if mode == "newNote" {
						m.revision++
					}
					return json.Marshal(map[string]any{"version": discoveryVersion, "decision": map[string]any{"action": "select_descriptions", "collections": []string{"things"}, "description_searches": []QuestionDescriptionLookup{q}}})
				}
				var meta questionFieldContext
				if json.Unmarshal(b, &meta) != nil || len(meta.Collections[0].Fields) != 1 || meta.Collections[0].Fields[0].ID != id {
					t.Fatal("handoff lost field metadata")
				}
				return queryProposal(wideCountPlan(id)), nil
			}))
			s.catalog, s.options.Meaning = p, m
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			if mode == "afterExecution" {
				s.executor = descriptionMutationExecutor{Executor: p, meaning: m}
			}
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer":
				if w.Code != 200 || out.Status != "answered" || calls != 3 || p.executions != 1 {
					t.Fatal(w.Code, w.Body.String())
				}
			case "newNote", "afterExecution":
				if w.Code != 409 || out.Result != nil {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				if w.Code != 200 || out.Reason != "invalid_proposal" || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}

func (m *pagedMeaning) DescriptionRevision(context.Context, string) (int64, error) {
	return m.revision, nil
}
func (m *pagedMeaning) Descriptions(_ context.Context, _ string, q schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	out := schemacatalog.DescriptionPage{Revision: m.revision}
	if q.Revision > 0 && q.Revision != m.revision {
		return out, ErrConflict
	}
	for _, d := range m.notes {
		scope := len(d.Scope.Collections) == 0
		for _, c := range d.Scope.Collections {
			scope = scope || c == q.Collection
		}
		if !scope || d.Deleted || d.ID <= q.AfterID || (d.Scope.Field != "" && !q.IncludeFields && d.Scope.Field != q.Field) || !strings.Contains(strings.ToLower(d.Text), strings.ToLower(q.Text)) {
			continue
		}
		if len(out.Descriptions) == q.Limit {
			out.NextID = out.Descriptions[len(out.Descriptions)-1].ID
			break
		}
		out.Descriptions = append(out.Descriptions, d)
	}
	if m.mutatePage && q.Text != "" {
		m.revision++
	}
	return out, nil
}
func descriptionDecision(q ...QuestionDescriptionLookup) []byte {
	b, _ := json.Marshal(map[string]any{"version": QuestionVersion, "decision": map[string]any{"status": "descriptions", "searches": q}})
	return b
}

func TestQuestionDescriptionNavigation(t *testing.T) {
	for _, mode := range []string{"answer", "secondPage", "undrained", "closure", "pathClosure", "inserted", "deleted", "duringPage", "wrongCursor", "wrongFilter", "repeat", "scope", "budget", "noSearch", "smallSchema", "zeroRevision", "broadOverflow", "emptyFallback"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			p := &describedCatalog{wideQuestionCatalog: base}
			m := &pagedMeaning{revision: 80}
			for i := 0; i < 48; i++ {
				m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("a%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: base.page.Fields[i].ID}, Text: "Unrelated archival attribute."})
			}
			m.notes = append(m.notes, schemacatalog.Description{ID: "z-target", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature measurement in degrees."})
			if mode == "smallSchema" {
				for _, f := range base.page.Fields {
					if f.ID == id {
						base.page.Fields = []jsonprofile.Field{f}
						break
					}
				}
			}
			if mode == "zeroRevision" {
				m.revision = 0
			}
			if mode == "broadOverflow" {
				for i := range m.notes {
					m.notes[i].Scope.Field = ""
				}
			}
			if mode == "secondPage" || mode == "undrained" || mode == "wrongFilter" {
				for i := 0; i < 9; i++ {
					m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("y%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Temperature measurement corroboration."})
				}
			}
			if mode == "closure" || mode == "pathClosure" || mode == "budget" {
				n := 1
				if mode == "budget" {
					n = 33
				}
				for i := 0; i < n; i++ {
					m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("z-conflict%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "This measures pressure, not heat. Contradictory guidance."})
				}
			}
			sort.Slice(m.notes, func(i, j int) bool { return m.notes[i].ID < m.notes[j].ID })
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, b []byte, schema map[string]any) ([]byte, error) {
				calls++
				var meta questionFieldContext
				if json.Unmarshal(b, &meta) != nil || meta.DescriptionNavigation == nil {
					t.Fatal("missing partial coverage")
				}
				q := QuestionDescriptionLookup{Collection: "things", Text: "temperature"}
				if calls == 1 {
					if len(meta.Descriptions) != 0 {
						t.Fatal("arbitrary first notes leaked as complete scope")
					}
					switch mode {
					case "inserted", "deleted":
						m.revision++
					case "duringPage":
						m.mutatePage = true
					case "wrongCursor":
						q.AfterID = "invented"
					case "scope":
						q.Collection = "other"
					case "noSearch":
						return queryProposal(wideCountPlan(id)), nil
					case "pathClosure":
						return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "zzReadings"}), nil
					case "emptyFallback":
						return descriptionDecision(QuestionDescriptionLookup{Collection: "things", Text: "unmatchedOne"}, QuestionDescriptionLookup{Collection: "things", Text: "unmatchedTwo"}), nil
					}
					return descriptionDecision(q), nil
				}
				if mode == "repeat" {
					return descriptionDecision(q), nil
				}
				if mode == "emptyFallback" && calls == 2 {
					wire, _ := json.Marshal(schema)
					if meta.DescriptionNavigation.EmptySearchesRemaining != 0 || strings.Contains(string(wire), `"descriptions"`) {
						t.Fatal("empty description loop still offered")
					}
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "zzReadings"}), nil
				}
				if (mode == "secondPage" || mode == "wrongFilter") && calls == 2 {
					q.AfterID = meta.DescriptionNavigation.Searches[0].NextID
					if q.AfterID == "" {
						t.Fatal("fixture did not page")
					}
					if mode == "wrongFilter" {
						q.Text = "measurement"
					}
					return descriptionDecision(q), nil
				}
				if mode == "closure" || mode == "pathClosure" {
					found := false
					for _, d := range meta.Descriptions {
						found = found || strings.Contains(d.Text, "pressure")
					}
					if !found {
						t.Fatal("nonmatching contradictory note hidden")
					}
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"ambiguous_request","clarification":"Which interpretation is correct?"}}`), nil
				}
				return queryProposal(wideCountPlan(id)), nil
			}))
			s.catalog, s.options.Meaning = p, m
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer", "secondPage", "smallSchema", "zeroRevision", "emptyFallback":
				if w.Code != 200 || out.Status != "answered" || p.executions != 1 || out.DescriptionNavigation == nil {
					t.Fatal(w.Code, w.Body.String())
				}
			case "inserted", "deleted", "duringPage":
				if w.Code != 409 || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			default:
				want := "invalid_proposal"
				if mode == "closure" || mode == "pathClosure" {
					want = "ambiguous_request"
				}
				if mode == "budget" || mode == "broadOverflow" {
					want = "metadata_budget"
				}
				if mode == "undrained" || mode == "noSearch" {
					want = "insufficient_context"
				}
				if w.Code != 200 || out.Reason != want || p.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
			}
		})
	}
}
