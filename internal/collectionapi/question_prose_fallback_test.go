package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestQuestionEmptyPathProseRecovery(t *testing.T) {
	for _, mode := range []string{"answer", "empty", "foreign", "revision", "closure", "bad-field", "once"} {
		t.Run(mode, func(t *testing.T) {
			base, id := wideQuestionFixture(t)
			p := &describedCatalog{wideQuestionCatalog: base}
			m := &pagedMeaning{revision: 80}
			for i := 0; i < 48; i++ {
				m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("a%03d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: base.page.Fields[i].ID}, Text: "Archival attribute."})
			}
			scope := "things"
			if mode == "foreign" {
				scope = "other"
			}
			if mode != "empty" {
				m.notes = append(m.notes, schemacatalog.Description{ID: "z-target", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{scope}, Field: id}, Text: "Temperature measurement in degrees."})
			}
			if mode == "closure" {
				m.notes = append(m.notes, schemacatalog.Description{ID: "zz-conflict", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: id}, Text: "Contradictory guidance: this measures pressure."})
			}
			m.mutatePage = mode == "revision"
			if mode == "bad-field" {
				p.mode = "source"
			}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "temperature"}, QuestionFieldLookup{Collection: "things", Text: "measurement"}), nil
				}
				var meta questionFieldContext
				if err := json.Unmarshal(raw, &meta); err != nil {
					t.Fatal(err)
				}
				if len(meta.Collections[0].Fields) != 1 || meta.Collections[0].Fields[0].ID != id || meta.DescriptionNavigation == nil || len(meta.DescriptionNavigation.Searches) != 2 {
					t.Fatal("fallback did not load exact field and provenance")
				}
				if mode == "closure" {
					if !strings.Contains(string(raw), "Contradictory guidance") {
						t.Fatal("unmatched conflicting note hidden")
					}
					return []byte(`{"version":"collection-question-v2","decision":{"status":"abstained","reason":"ambiguous_request"}}`), nil
				}
				if mode == "once" {
					return fieldDecision(QuestionFieldLookup{Collection: "things", Text: "unresolved-a"}, QuestionFieldLookup{Collection: "things", Text: "unresolved-b"}), nil
				}
				return queryProposal(wideCountPlan(id)), nil
			}))
			s.catalog, s.options.Meaning = p, m
			w := request(s, "POST", "/v2/questions", questionBody, nil)
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			switch mode {
			case "answer":
				if w.Code != 200 || out.Status != "answered" || calls != 2 || base.executions != 1 || out.FieldNavigation.EmptySearchesRemaining != 2 {
					t.Fatal(w.Code, w.Body.String(), calls)
				}
			case "revision", "bad-field":
				if w.Code != 409 || base.executions != 0 || calls != 1 {
					t.Fatal(w.Code, w.Body.String(), calls)
				}
			case "closure":
				if out.Reason != "ambiguous_request" || base.executions != 0 {
					t.Fatal(w.Body.String())
				}
			default:
				if out.Reason != "insufficient_context" || base.executions != 0 || out.Result != nil {
					t.Fatal(w.Body.String())
				}
				if mode == "once" && (calls != 2 || len(out.DescriptionNavigation.Searches) != 2) {
					t.Fatal("prose fallback repeated")
				}
			}
		})
	}
}

func TestQuestionProseFallbackBounds(t *testing.T) {
	p := &preparedQuestion{metadata: QuestionContext{DescriptionNavigation: &QuestionDescriptionNavigation{PartialCollections: []string{"a"}, EmptySearchesRemaining: 2}}}
	var pages []QuestionFieldSearch
	for i := 0; i < 6; i++ {
		pages = append(pages, QuestionFieldSearch{QuestionFieldLookup: QuestionFieldLookup{Collection: "a", Text: fmt.Sprint(i)}})
	}
	if got := questionProseFallback(p, pages); len(got) != 4 {
		t.Fatal(got)
	}
	p.metadata.DescriptionNavigation.Searches = make([]QuestionDescriptionSearch, 7)
	if got := questionProseFallback(p, pages); len(got) != 1 {
		t.Fatal(got)
	}
	p.metadata.DescriptionNavigation.EmptySearchesRemaining = 0
	if got := questionProseFallback(p, pages); len(got) != 0 {
		t.Fatal(got)
	}
	p.metadata.DescriptionNavigation.EmptySearchesRemaining = 2
	for i := range pages {
		pages[i].NextPath = "continuation"
	}
	if got := questionProseFallback(p, pages); len(got) != 0 {
		t.Fatal("partial page treated as complete absence")
	}
}
