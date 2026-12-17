package collectionapi

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type frontierMeaning struct {
	questionMeaning
	mode    string
	revoked bool
	reads   []string
}

type frontierPublicationCatalog struct {
	Catalog
	advanced bool
}

func (c *frontierPublicationCatalog) Schema(ctx context.Context, col jsonprofile.Collection, after []After) (Schema, error) {
	g, err := c.Catalog.Schema(ctx, col, after)
	if col.CollectionID == "leaf" {
		c.advanced = true // The speculative neighbor publishes after its lookup.
		g.Generation, g.Source = 8, "leaf-new"
	}
	return g, err
}
func (c *frontierPublicationCatalog) Fields(ctx context.Context, col jsonprofile.Collection, search FieldSearch) (FieldPage, error) {
	p, err := c.Catalog.Fields(ctx, col, search)
	if col.CollectionID == "leaf" {
		p.Generation, p.Source = 8, "leaf-new"
	}
	return p, err
}

func TestDiscoveryRestagesForwardSpeculativeNeighbor(t *testing.T) {
	base, _ := questionFixture(t)
	c := &frontierPublicationCatalog{Catalog: base}
	m := &frontierMeaning{questionMeaning: questionMeaning{revision: 1}}
	calls := 0
	s := questionServer(t, base, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
		calls++
		if calls == 1 {
			return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
		}
		var meta discoveryContext
		if json.Unmarshal(b, &meta) != nil || meta.QueryMetadata == nil || len(meta.QueryMetadata.Collections) != 3 {
			t.Fatal("frontier not restaged", string(b))
		}
		plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
		return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
	}))
	s.catalog, s.options.Meaning = c, m
	s.options.Questions.MaxCollections = 3
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		g := int64(7)
		if q.ExactCollection == "leaf" && c.advanced {
			g = 8
		}
		return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: g}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 200 || calls != 2 || base.executions != 1 {
		t.Fatal(w.Code, w.Body.String(), calls)
	}
}

func (m *frontierMeaning) Relations(ctx context.Context, _ string, in schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
	m.reads = append(m.reads, in.Collection)
	if in.Collection == "related" {
		switch m.mode {
		case "failure":
			return schemacatalog.RelationPage{}, ErrNotReady
		case "timeout":
			<-ctx.Done()
			return schemacatalog.RelationPage{}, ctx.Err()
		}
	}
	var page schemacatalog.RelationPage
	for _, pair := range [][3]string{{"one", "things", "related"}, {"two", "related", "leaf"}, {"three", "leaf", "beyond"}} {
		if pair[1] == in.Collection || pair[2] == in.Collection {
			page.Relations = append(page.Relations, schemacatalog.DeclaredRelation{ID: pair[0], Revision: 1, State: "approved", Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: pair[1]}, Right: schemacatalog.RelationEndpoint{Collection: pair[2]}}})
		}
	}
	if in.Collection == "related" {
		if m.mode == "partial" {
			page.NextID = "more"
		}
		if m.mode == "overflow" {
			for _, id := range []string{"extra1", "extra2"} {
				page.Relations = append(page.Relations, schemacatalog.DeclaredRelation{ID: id, Revision: 1, State: "approved", Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: "related"}, Right: schemacatalog.RelationEndpoint{Collection: id}}})
			}
		}
	}
	return page, nil
}

func (m *frontierMeaning) Relation(_ context.Context, _ string, id string) (schemacatalog.DeclaredRelation, error) {
	state := "approved"
	if id == "two" && m.revoked {
		state = "revoked"
	}
	for _, pair := range [][3]string{{"one", "things", "related"}, {"two", "related", "leaf"}, {"three", "leaf", "beyond"}, {"extra1", "related", "extra1"}, {"extra2", "related", "extra2"}} {
		if pair[0] == id {
			return schemacatalog.DeclaredRelation{ID: id, Revision: 1, State: state, Definition: schemacatalog.RelationDefinition{Left: schemacatalog.RelationEndpoint{Collection: pair[1]}, Right: schemacatalog.RelationEndpoint{Collection: pair[2]}}}, nil
		}
	}
	return schemacatalog.DeclaredRelation{}, ErrMissing
}

func TestDiscoveryFrontierAtomicAdmissionAndFences(t *testing.T) {
	for _, mode := range []string{"answer", "source", "post-source", "revoked", "post-revoked", "partial", "failure", "timeout", "overflow", "context-overflow", "unverified", "wide-answer", "wide-revoked", "wide-partial", "wide-failure", "wide-timeout", "wide-overflow", "wide-unverified"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			wide := strings.HasPrefix(mode, "wide-")
			mode = strings.TrimPrefix(mode, "wide-")
			if wide {
				p.page.NextPath = "more-fields"
			}
			m := &frontierMeaning{questionMeaning: questionMeaning{revision: 1}, mode: mode}
			catalog := &discoverySourceCatalog{Catalog: p}
			calls := 0
			navigationOnly := mode == "context-overflow"
			fallback := mode == "partial" || mode == "failure" || mode == "timeout" || mode == "overflow" || mode == "unverified"
			s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, body []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
				}
				if calls != 2 {
					t.Fatal("unexpected extra model call")
				}
				var meta discoveryContext
				json.Unmarshal(body, &meta)
				encoded, _ := json.Marshal(schema)
				if len(body)+len(encoded)+len(instructions) > discoveryContextBytes {
					t.Fatal("context cap bypassed")
				}
				if fallback {
					if strings.Contains(string(body), `"leaf"`) || strings.Contains(string(encoded), `"leaf"`) || len(meta.Inspections) != 1 {
						t.Fatal("discarded frontier leaked into context", string(body))
					}
					return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "insufficient_context", Clarification: "Continue with explicit scope."}), nil
				}
				if (!wide && !navigationOnly && (meta.QueryMetadata == nil || len(meta.QueryMetadata.Collections) != 3)) || len(meta.Inspections) != 2 || strings.Contains(string(body), `"beyond"`) {
					t.Fatal("missing frontier or recursive expansion", string(body))
				}
				if wide && (meta.QueryMetadata != nil || !strings.Contains(string(encoded), `"leaf"`) || !strings.Contains(string(encoded), `"select_fields"`)) {
					t.Fatal("wide frontier must offer bounded field handoff, not complete query metadata", string(body))
				}
				if navigationOnly && (meta.QueryMetadata != nil || !strings.Contains(string(encoded), `"leaf"`) || !strings.Contains(string(encoded), `"select"`)) {
					t.Fatal("oversized combined metadata must retain bounded scope-only handoff", string(body))
				}
				if mode == "source" {
					catalog.changed = "leaf"
				}
				if mode == "revoked" {
					m.revoked = true
				}
				if wide || navigationOnly {
					return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "insufficient_context", Clarification: "Test stops at verified field handoff."}), nil
				}
				plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
			}))
			s.catalog, s.options.Meaning = catalog, m
			s.options.Questions.MaxCollections = 3 // stop before "beyond" at this fixture's configured boundary
			if mode == "context-overflow" {
				s.catalog = frontierWideCatalog{Catalog: catalog}
			}
			if strings.HasPrefix(mode, "post-") {
				s.executor = discoveryAfterExecutor{Executor: p, after: func() {
					if mode == "post-source" {
						catalog.changed = "leaf"
					} else {
						m.revoked = true
					}
				}}
			}
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				if tenant != "tenant" {
					t.Fatal("tenant boundary")
				}
				if in.ExactCollection != "" {
					in.Text = in.ExactCollection
				}
				if mode == "unverified" && in.Text == "leaf" {
					return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "leaf-other", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
				}
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: in.Text, Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			for _, id := range m.reads {
				if id == "beyond" {
					t.Fatal("frontier walked recursively")
				}
			}
			if calls != 2 {
				t.Fatal("call count", calls)
			}
			if !fallback && mode != "answer" && !navigationOnly {
				want := 0
				if strings.HasPrefix(mode, "post-") {
					want = 1
				}
				if w.Code != 409 || p.executions != want || strings.Contains(w.Body.String(), "executed_queries") {
					t.Fatal(w.Code, w.Body.String())
				}
				return
			}
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			if w.Code != 200 {
				t.Fatal(w.Code, w.Body.String())
			}
			if fallback {
				if p.executions != 0 || len(out.Discovery.Prefetched) != 1 || len(out.Discovery.RelatedCollections) != 1 {
					t.Fatal(w.Body.String())
				}
			} else if wide || navigationOnly {
				if out.Status != "abstained" || p.executions != 0 || len(out.Discovery.Prefetched) != 2 {
					t.Fatal(w.Body.String())
				}
			} else if out.Status != "answered" || out.Result.Count != 42 || len(out.Discovery.Prefetched) != 2 || len(out.Discovery.SelectedScope) != 1 {
				t.Fatal(w.Body.String())
			}
		})
	}
}

type frontierWideCatalog struct{ Catalog }

func (c frontierWideCatalog) Fields(ctx context.Context, col jsonprofile.Collection, in FieldSearch) (FieldPage, error) {
	page, err := c.Catalog.Fields(ctx, col, in)
	if col.CollectionID == "leaf" {
		page.Fields = append([]jsonprofile.Field(nil), page.Fields...)
		page.Fields[0].Path = strings.Repeat("x", discoveryContextBytes)
	}
	return page, err
}
