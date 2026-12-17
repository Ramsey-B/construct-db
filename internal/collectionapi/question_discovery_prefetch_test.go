package collectionapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type prefetchMeaning struct {
	discoveryMeaning
	mode  string
	reads int
}

func (m *prefetchMeaning) Descriptions(ctx context.Context, tenant string, in schemacatalog.DescriptionSearch) (schemacatalog.DescriptionPage, error) {
	m.reads++
	switch m.mode {
	case "error":
		return schemacatalog.DescriptionPage{}, errors.New("private prefetch failure")
	case "timeout":
		<-ctx.Done()
		return schemacatalog.DescriptionPage{}, ctx.Err()
	case "oversized":
		return schemacatalog.DescriptionPage{Descriptions: []schemacatalog.Description{{ID: "note", Revision: 1, Text: strings.Repeat("x", 40<<10)}}}, nil
	case "conflicting-notes":
		return schemacatalog.DescriptionPage{Descriptions: []schemacatalog.Description{{ID: "note", Revision: 1}, {ID: "note", Revision: 2}}}, nil
	}
	return m.questionMeaning.Descriptions(ctx, tenant, in)
}

func (m *prefetchMeaning) Relations(ctx context.Context, tenant string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	page, err := m.discoveryMeaning.Relations(ctx, tenant, in)
	if m.mode == "conflicting-relations" {
		other := page.Relations[0]
		other.Revision++
		page.Relations = append(page.Relations, other)
	}
	return page, err
}

func TestDiscoveryInspectionConflictingRevisions(t *testing.T) {
	for _, mode := range []string{"conflicting-notes", "conflicting-relations"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &prefetchMeaning{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}, mode: mode}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}), nil
				}
				t.Fatal("conflicting metadata reached provider")
				return nil, nil
			}))
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				id := "things"
				if in.ExactCollection != "" {
					id = in.ExactCollection
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: id, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if w.Code != 409 || calls != 1 || p.executions != 0 {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}

func TestDiscoveryPrefetchFallbackDoesNotLeakState(t *testing.T) {
	for _, mode := range []string{"error", "timeout", "oversized"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &prefetchMeaning{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}, mode: mode}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, schema map[string]any) ([]byte, error) {
				calls++
				switch calls {
				case 1:
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
				case 2:
					var meta discoveryContext
					json.Unmarshal(b, &meta)
					wire, _ := json.Marshal(schema)
					if len(meta.Inspections) != 0 || strings.Contains(string(wire), `"related"`) || strings.Contains(string(b), "private prefetch failure") {
						t.Fatal("discarded prefetch escaped into model input", string(b))
					}
					m.mode = ""
					return discoveryProposal(discoveryDecision{Action: "inspect", Collection: "things"}), nil
				case 3:
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				default:
					return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
				}
			}))
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" {
					t.Fatal("foreign tenant")
				}
				id := in.Text
				if in.ExactCollection != "" {
					id = in.ExactCollection
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: id, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			start := time.Now()
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			// Explicit recovery also gets one bounded speculative frontier read.
			if w.Code != 200 || calls != 4 || out.Status != "answered" || out.Result == nil || out.Result.Count != 42 || len(out.Discovery.Prefetched) != 0 || len(out.Discovery.Inspected) != 1 || m.reads != 13 {
				t.Fatal("ordinary inspection did not recover", w.Code, w.Body.String(), calls, m.reads)
			}
			if mode == "timeout" && time.Since(start) > 2*time.Second {
				t.Fatal("prefetch timeout not bounded")
			}
		})
	}
}

func TestDiscoveryPrefetchDoesNotChooseAmbiguousOrPartialPages(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(map[bool]string{false: "multiple", true: "continuation"}[partial], func(t *testing.T) {
			p, _ := questionFixture(t)
			m := &prefetchMeaning{discoveryMeaning: discoveryMeaning{questionMeaning: questionMeaning{revision: 1}}}
			calls := 0
			s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					limit := 20
					if partial {
						limit = 1
					}
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: limit}}), nil
				}
				return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Specify the collection."}), nil
			}))
			s.options.Meaning = m
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				if partial {
					page.NextCollection = "things"
				} else {
					page.Collections = append(page.Collections, schemacatalog.CollectionEntry{Collection: "things2", Generation: 7})
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			if w.Code != 200 || m.reads != 0 || p.executions != 0 || strings.Contains(w.Body.String(), `"prefetched"`) {
				t.Fatal(w.Code, w.Body.String(), m.reads)
			}
		})
	}
}

func TestDiscoveryPrefetchedDescriptionIsFenced(t *testing.T) {
	p, _ := questionFixture(t)
	m := &questionMeaning{revision: 1}
	calls := 0
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20}}), nil
		}
		m.revision = 2
		return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
	}))
	s.options.Meaning = m
	s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 409 || calls != 2 || p.executions != 0 || strings.Contains(w.Body.String(), "executed_queries") {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
}
