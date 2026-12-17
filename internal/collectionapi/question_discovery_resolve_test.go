package collectionapi

import (
	"context"
	"encoding/json"
	"testing"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryExactResolution(t *testing.T) {
	for _, mode := range []string{"answer", "wrong-entry", "continuation", "stale", "miss", "repeat", "empty"} {
		t.Run(mode, func(t *testing.T) {
			p, _ := questionFixture(t)
			calls, reads := 0, 0
			s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, b []byte, _ map[string]any) ([]byte, error) {
				calls++
				if calls == 1 || mode == "repeat" {
					id := "things"
					if mode == "empty" {
						id = ""
					}
					// Keep the required key even for invalid empty input.
					return json.Marshal(map[string]any{"version": discoveryVersion, "decision": map[string]any{"action": "resolve", "collection": id}})
				}
				if mode == "miss" {
					// An unresolved identity must not enter the selectable set.
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				}
				if mode == "stale" {
					return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
				}
				var meta discoveryContext
				if json.Unmarshal(b, &meta) != nil || meta.QueryMetadata == nil || len(meta.QueryMetadata.Collections) != 1 {
					t.Fatal("exact identity did not admit bounded query metadata", string(b))
				}
				plan, _ := json.Marshal(queryspec.Plan{Version: queryspec.JoinTreeV1, Collection: "things", Output: "things", Mode: "count"})
				return discoveryProposal(discoveryDecision{Action: "query", Collections: []string{"things"}, Plan: plan}), nil
			}))
			s.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				reads++
				if tenant != "tenant" || in.ExactCollection != "things" || in.Limit != 1 || in.Text != "" || in.FieldText != "" || in.AfterCollection != "" {
					t.Fatal("not a bounded authenticated identity lookup", in)
				}
				page := schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}
				switch mode {
				case "wrong-entry":
					page.Collections[0].Collection = "archive_things"
				case "continuation":
					page.NextCollection = "things"
				case "stale":
					page.Collections[0].Generation = 6
				case "miss":
					page.Collections = nil
				}
				return page, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			var out QuestionResult
			json.Unmarshal(w.Body.Bytes(), &out)
			if mode == "answer" {
				if w.Code != 200 || calls != 2 || reads != 6 || p.executions != 1 || out.Status != "answered" || out.Result.Count != 42 || !out.Discovery.CombinedPlanning || out.Discovery.Searches[0].Request.ExactCollection != "things" {
					t.Fatal(w.Code, w.Body.String(), calls, reads)
				}
				return
			}
			if p.executions != 0 || len(out.ExecutedQueries) != 0 {
				t.Fatal("invalid resolution executed", w.Body.String())
			}
			want := 200
			if mode == "wrong-entry" || mode == "continuation" || mode == "stale" {
				want = 409
			}
			if w.Code != want {
				t.Fatal(w.Code, w.Body.String())
			}
			if want == 200 {
				reason := "invalid_proposal"
				if mode == "repeat" {
					reason = "metadata_budget"
				}
				if out.Reason != reason {
					t.Fatal(w.Body.String())
				}
			}
			maxReads := 3
			if mode == "stale" {
				// A forward header gets one extra evidence replay; a permanently
				// lagging collection entry must still conflict, not loop or execute.
				maxReads = 4
			}
			if reads > maxReads {
				t.Fatal("resolution exceeded bounded evidence rechecks", reads)
			}
		})
	}
}

func TestDiscoveryExactMissCanRecoverBySearch(t *testing.T) {
	p, _ := questionFixture(t)
	calls, reads := 0, 0
	s := questionServer(t, p, proposalFunc(func(context.Context, string, []byte, map[string]any) ([]byte, error) {
		calls++
		switch calls {
		case 1:
			return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "Things"}), nil
		case 2:
			return discoveryProposal(discoveryDecision{Action: "search", Search: &schemacatalog.CollectionSearch{Limit: 20, Text: "things"}}), nil
		case 3:
			return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"things"}}), nil
		default:
			return queryProposal(queryspec.Plan{Collection: "things", Output: "left", Mode: "count"}), nil
		}
	}))
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, in schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		reads++
		page := schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked"}
		if in.ExactCollection == "" {
			page.Collections = []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}
		}
		return page, nil
	})
	w := request(s, "POST", "/v2/questions", discoverBody, nil)
	if w.Code != 200 || p.executions != 1 || reads != 18 || calls != 4 {
		t.Fatal(w.Code, w.Body.String(), reads, calls)
	}
}
