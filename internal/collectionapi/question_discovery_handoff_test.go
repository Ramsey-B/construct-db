package collectionapi

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestDiscoveryDescriptionHandoffUsesNegativeEvidence(t *testing.T) {
	base, _ := questionFixture(t)
	s := questionServer(t, base, nil)
	known := map[string]int64{"empty": 7, "partial": 7, "notes": 7, "unread": 7}
	meta := discoveryContext{Inspections: []discoveryInspection{
		{Collection: "empty"},
		{Collection: "partial", MoreDescriptions: true},
		{Collection: "notes", Descriptions: []QuestionDescription{{ID: "note", Revision: 1}}},
	}}
	want := []string{"notes", "partial", "unread"}
	if got := discoveryDescriptionCandidates(meta, known); !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
	_, schema, _ := s.discoveryFieldHandoff(meta, known, nil, true)
	for _, b := range schema["properties"].(map[string]any)["decision"].(map[string]any)["anyOf"].([]any) {
		props := b.(map[string]any)["properties"].(map[string]any)
		if props["action"].(map[string]any)["enum"].([]string)[0] != "select_descriptions" {
			continue
		}
		ids := props["description_searches"].(map[string]any)["items"].(map[string]any)["properties"].(map[string]any)["collection"].(map[string]any)["enum"]
		if !reflect.DeepEqual(ids, want) {
			t.Fatal("description targets not evidence-bound", ids)
		}
		scope := props["collections"].(map[string]any)["items"].(map[string]any)["enum"].([]string)
		if len(scope) != 4 {
			t.Fatal("empty descriptions removed valid execution scope", scope)
		}
		return
	}
	t.Fatal("useful prose handoff missing")
}

func TestDiscoveryEmptyDescriptionsOmitActionAndRejectForgery(t *testing.T) {
	for _, changeRevision := range []bool{false, true} {
		t.Run(map[bool]string{false: "forged-action", true: "new-note"}[changeRevision], func(t *testing.T) {
			base, _ := wideQuestionFixture(t)
			meaning := &pagedMeaning{revision: 1}
			calls := 0
			s := questionServer(t, base.questionPorts, proposalFunc(func(_ context.Context, _ string, _ []byte, schema map[string]any) ([]byte, error) {
				calls++
				if calls == 1 {
					return discoveryProposal(discoveryDecision{Action: "resolve", Collection: "things"}), nil
				}
				wire, _ := json.Marshal(schema)
				if strings.Contains(string(wire), "select_descriptions") || !strings.Contains(string(wire), "select_fields") {
					t.Fatal("empty prose search offered or ordinary field handoff lost")
				}
				if changeRevision {
					meaning.revision++
				}
				// The server must enforce omission independently of a model's
				// structured-output decoder, including an empty-to-present race.
				return json.Marshal(map[string]any{"version": discoveryVersion, "decision": map[string]any{"action": "select_descriptions", "collections": []string{"things"}, "description_searches": []QuestionDescriptionLookup{{Collection: "things", Text: "temperature"}}}})
			}))
			s.catalog, s.options.Meaning = base, meaning
			s.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
				return schemacatalog.CollectionPage{Collections: []schemacatalog.CollectionEntry{{Collection: "things", Generation: 7}}, Coverage: "published_schemas_only", Freshness: "unchecked"}, nil
			})
			w := request(s, "POST", "/v2/questions", discoverBody, nil)
			want := 200
			if changeRevision {
				want = 409
			}
			if w.Code != want || calls != 2 || base.executions != 0 || (!changeRevision && !strings.Contains(w.Body.String(), "invalid_proposal")) {
				t.Fatal(w.Code, w.Body.String(), calls)
			}
		})
	}
}
