package collectionapi

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryMatchBatchBounds(t *testing.T) {
	for _, mode := range []string{"ready", "partial", "paged-search", "too-many", "replay-budget", "failure", "timeout", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			s := questionServer(t, p, nil)
			meaning := &frontierMeaning{questionMeaning: questionMeaning{revision: 1}, mode: mode}
			s.options.Meaning = meaning
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "archive", Generation: 7}, {Collection: "things", Generation: 7}}}
			known := map[string]int64{"archive": 7, "things": 7}
			if mode == "paged-search" {
				page.NextCollection = "things"
			}
			if mode == "too-many" {
				for i := 0; i < 7; i++ {
					page.Collections = append(page.Collections, schemacatalog.CollectionEntry{Collection: fmt.Sprintf("extra%d", i), Generation: 7})
				}
			}
			prior := 0
			if mode == "replay-budget" {
				prior = s.questionPolicy().DiscoveryCalls + s.questionPolicy().MaxCollections - 2
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "cancelled" {
				cancel()
			}
			before := maps.Clone(known)
			got := s.prefetchDiscoveryMatches(ctx, "tenant", page, known, map[string]bool{}, prior)
			if !reflect.DeepEqual(before, known) {
				t.Fatal("speculative work mutated visible candidates")
			}
			if mode != "ready" && mode != "partial" {
				if got != nil {
					t.Fatal("failed/budgeted batch leaked evidence", got)
				}
				return
			}
			var ids []string
			for _, in := range got {
				ids = append(ids, in.Collection)
			}
			if !reflect.DeepEqual(ids, []string{"archive", "things", "related"}) || got[2].RelatedCollections[0].Collection != "leaf" {
				t.Fatal("all matches and one frontier must be staged", got)
			}
			if mode == "partial" && !got[2].MoreRelations {
				t.Fatal("partial neighborhood must remain explicitly incomplete")
			}
		})
	}
}

func TestDiscoveryInspectionRetainsBroadMeaningBehindFields(t *testing.T) {
	p, _ := questionFixture(t)
	s := questionServer(t, p, nil)
	m := &pagedMeaning{revision: 1}
	for i := 0; i < 12; i++ {
		m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("a%02d", i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}, Field: "field"}, Text: "Field note"})
	}
	m.notes = append(m.notes, schemacatalog.Description{ID: "z-meaning", Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{"things"}}, Text: "Current population, not archives"})
	s.options.Meaning = m
	inspection, err := s.readDiscoveryInspection(context.Background(), "tenant", "things", map[string]int64{"things": 7})
	if err != nil || !inspection.MoreDescriptions || len(inspection.Descriptions) != 9 || inspection.Descriptions[8].ID != "z-meaning" {
		t.Fatal("broad meaning hidden or partial page misrepresented", inspection, err)
	}
	m.notes[12].Text = "Changed population"
	fresh, err := s.readDiscoveryInspection(context.Background(), "tenant", "things", map[string]int64{"things": 7})
	if err != nil || sameDiscoveryInspection(inspection, fresh) {
		t.Fatal("broad meaning drift ignored", err)
	}
}

func TestDiscoveryMatchBatchContextFallback(t *testing.T) {
	p, _ := questionFixture(t)
	m := &pagedMeaning{revision: 1}
	for _, col := range []string{"related", "things"} {
		for i := 0; i < 8; i++ {
			m.notes = append(m.notes, schemacatalog.Description{ID: fmt.Sprintf("%s-%d", col, i), Revision: 1, Scope: schemacatalog.DescriptionScope{Collections: []string{col}}, Text: strings.Repeat("x", 2048)})
		}
	}
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{DescriptionText: "population", Limit: 20}}), nil
		}
		var meta discoveryContext
		if json.Unmarshal(b, &meta) != nil || len(meta.Inspections) != 0 || len(meta.Searches[0].Page.Collections) != 2 {
			t.Fatal("oversized speculative meanings admitted or candidates dropped", string(b))
		}
		return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which population?"}), nil
	}))
	s.options.Meaning = m
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "related", Generation: 7}, {Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"Count the population"}`, nil)
	var out QuestionResult
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	if w.Code != 200 || calls != 2 || out.Reason != "ambiguous_request" || p.executions != 0 || len(out.Discovery.Prefetched) != 0 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
}

func TestDiscoveryHandoffBeyondSelectedScopeBudget(t *testing.T) {
	for _, mode := range []string{"answer", "membership-drift", "meaning-drift", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			base, field := wideQuestionFixture(t)
			meaning := &pagedMeaning{revision: 1}
			entries := []schemacatalog.CollectionEntry{}
			for i := 0; i < 9; i++ {
				entries = append(entries, schemacatalog.CollectionEntry{Collection: fmt.Sprintf("archive%d", i), Generation: 7})
			}
			entries = append(entries, schemacatalog.CollectionEntry{Collection: "things", Generation: 7})
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				switch calls {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Text: "things", Limit: 20}}), nil
				case 2:
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "things"}), nil
				case 3:
					wire, _ := json.Marshal(schema)
					var meta discoveryContext
					_ = json.Unmarshal(body, &meta)
					if !strings.Contains(string(wire), "select_fields") || len(meta.Searches[0].Page.Collections) != 10 {
						t.Fatal("candidate count disabled handoff or pruned alternatives", string(body), string(wire))
					}
					if mode == "ambiguous" {
						return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which population?"}), nil
					}
					return discoveryProposal(discoveryDecision{Action: "select_fields", Collections: []string{"things"}, FieldSearches: []QuestionFieldLookup{{Collection: "things", Text: "zzReadings"}}}), nil
				}
				if mode == "membership-drift" {
					entries[0].Collection = "changed"
				}
				if mode == "meaning-drift" {
					meaning.revision++
				}
				return queryProposal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count", Predicates: []queryspec.Predicate{{Side: "things", Field: field, Op: "gt", Value: json.RawMessage("10")}}}), nil
			}))
			s.catalog, s.options.Meaning = base, meaning
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: append([]schemacatalog.CollectionEntry(nil), entries...), Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", `{"question":"Count things with zzReadings above 10"}`, nil)
			if strings.Contains(mode, "drift") {
				if w.Code != 409 || base.executions != 0 {
					t.Fatal(w.Code, w.Body.String())
				}
				return
			}
			var out QuestionResult
			_ = json.Unmarshal(w.Body.Bytes(), &out)
			if mode == "ambiguous" {
				if out.Reason != "ambiguous_request" || calls != 3 || base.executions != 0 {
					t.Fatal(w.Body.String(), calls)
				}
			} else if w.Code != 200 || out.Status != "answered" || calls != 4 || base.executions != 1 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}
