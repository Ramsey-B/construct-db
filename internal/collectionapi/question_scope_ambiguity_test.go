package collectionapi

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestIndistinguishableSourceHintsRequireCompleteMeaning(t *testing.T) {
	for _, mode := range []string{"complete", "unfenced", "partial-fields", "partial-meaning", "prose", "tags", "named", "followup", "different", "multi-source"} {
		t.Run(mode, func(t *testing.T) {
			rev := int64(3)
			p := &preparedQuestion{descriptionRevision: &rev}
			meta := discoveryContext{Question: "Count specimens by batch"}
			for _, id := range []string{"b", "a"} {
				// IDs must not accidentally occur in the literal question.
				id = "opaque-" + id
				p.metadata.Collections = append(p.metadata.Collections, QuestionCollection{Collection: id, Fields: []QuestionField{{ID: id, Path: `$["batch"]`, Types: map[string]int64{"string": 1}}}})
				meta.Candidates = append(meta.Candidates, schemacatalog.CollectionCard{Collection: id, Matches: []schemacatalog.NavigationMatch{{Kind: "field", Text: "batch", Path: `$["batch"]`}}})
			}
			want := mode == "complete" || mode == "multi-source"
			switch mode {
			case "unfenced":
				p.descriptionRevision = nil
			case "partial-fields":
				p.metadata.Collections[0].FieldsPartial = true
			case "partial-meaning":
				p.metadata.DescriptionNavigation = &QuestionDescriptionNavigation{PartialCollections: []string{"opaque-b"}}
			case "prose":
				p.metadata.Descriptions = []QuestionDescription{{Text: "Use current specimen data"}}
			case "tags":
				p.metadata.Collections[0].Tags = []string{"current"}
			case "named":
				meta.Question += " in opaque-a"
			case "followup":
				meta.FollowUp = &QuestionFollowUpContext{}
			case "different":
				p.metadata.Collections[0].Fields[0].Path = `$["plannedBatch"]`
			case "multi-source":
				if !indistinguishableFieldScope(meta, p, []string{"opaque-a", "opaque-b"}) {
					t.Fatal("indistinguishable populations must not be silently unioned")
				}
			}
			got := indistinguishableSourceGroups(meta, p)
			if want && !reflect.DeepEqual(got, [][]string{{"opaque-a", "opaque-b"}}) || !want && len(got) != 0 {
				t.Fatal(mode, got)
			}
			if p.metadata.Collections[0].Collection != "opaque-b" {
				t.Fatal("hint mutated authoritative metadata")
			}
		})
	}
}

func TestDiscoverySuppliesAmbiguityEvidenceWithoutRemovingTools(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, instructions string, raw []byte, schema map[string]any) ([]byte, error) {
		calls++
		var meta discoveryContext
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(meta.IndistinguishableSources, [][]string{{"alternative", "things"}}) ||
			!(strings.Contains(instructions, discoveryAmbiguityInstructions) || instructions == requirementDraftInstructions) {
			t.Fatal("missing ambiguity evidence", string(raw))
		}
		wire, _ := json.Marshal(schema)
		for _, action := range []string{"search", "inspect", "query", "find_path"} {
			if !strings.Contains(string(wire), `"`+action+`"`) {
				t.Fatal("useful action removed", action)
			}
		}
		return discoveryProposal(discoveryDecision{Action: "abstained", Reason: "ambiguous_request", Clarification: "Which source should I count?"}), nil
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		var cards []schemacatalog.CollectionCard
		for _, id := range []string{"things", "alternative"} {
			cards = append(cards, schemacatalog.CollectionCard{Collection: id, Generation: 7, Matches: []schemacatalog.NavigationMatch{{Kind: "field", Text: "n", Path: `$["n"]`}}})
		}
		return schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable", Cards: cards}, nil
	})
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked", Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}}, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"How many specimen records have n equal to 1?"}`, nil)
	if w.Code != 200 || calls != 1 || p.executions != 0 || !strings.Contains(w.Body.String(), `"reason":"ambiguous_request"`) {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
}

func TestDiscoveryRejectsSilentUnionOfIndistinguishableSources(t *testing.T) {
	p, _ := questionFixture(t)
	calls := 0
	s := questionServer(t, p, proposalFunc(func(_ context.Context, _ string, raw []byte, _ map[string]any) ([]byte, error) {
		calls++
		var meta discoveryContext
		if err := json.Unmarshal(raw, &meta); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(meta.IndistinguishableSources, [][]string{{"alternative", "things"}}) {
			t.Fatal("missing ambiguity evidence", string(raw))
		}
		return discoveryProposal(discoveryDecision{Action: "select", Collections: []string{"alternative", "things"}}), nil
	}))
	s.options.Meaning = &pagedMeaning{revision: 1}
	s.options.Navigation = navigationReaderFunc(func(context.Context, string, schemacatalog.NavigationSearch) (schemacatalog.NavigationPage, error) {
		var cards []schemacatalog.CollectionCard
		for _, id := range []string{"things", "alternative"} {
			cards = append(cards, schemacatalog.CollectionCard{Collection: id, Generation: 7, Matches: []schemacatalog.NavigationMatch{{Kind: "field", Text: "n", Path: `$["n"]`}}})
		}
		return schemacatalog.NavigationPage{Coverage: "published_schemas_only", SemanticCoverage: "unavailable", Cards: cards}, nil
	})
	s.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, q schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{Coverage: "published_schemas_only", Freshness: "unchecked", Collections: []schemacatalog.CollectionEntry{{Collection: q.ExactCollection, Generation: 7}}}, nil
	})
	w := request(s, "POST", "/v2/questions", `{"question":"How many specimen records have n equal to 1?"}`, nil)
	if w.Code != 200 || calls != 1 || p.executions != 0 || !strings.Contains(w.Body.String(), `"reason":"ambiguous_request"`) {
		t.Fatal(w.Code, w.Body.String(), calls, p.executions)
	}
}

func TestIndistinguishableFieldScope(t *testing.T) {
	for _, mode := range []string{"identical", "different-counts", "different-path", "partial", "named", "prose", "non-field-match", "silent-union", "explicit-union", "tags"} {
		t.Run(mode, func(t *testing.T) {
			meta := discoveryContext{Question: "Count specimens with batch B-12"}
			p := &preparedQuestion{}
			for _, col := range []string{"opaque-a", "opaque-b"} {
				meta.Candidates = append(meta.Candidates, schemacatalog.CollectionCard{Collection: col, Matches: []schemacatalog.NavigationMatch{{Kind: "field", Text: "batch", Path: `$["batch"]`}}})
				p.metadata.Collections = append(p.metadata.Collections, QuestionCollection{Collection: col, Fields: []QuestionField{{ID: col + "-field", Path: `$["batch"]`, Types: map[string]int64{"string": 2}}}})
			}
			selected := []string{"opaque-a"}
			want := false
			switch mode {
			case "identical":
				want = true
			case "different-counts":
				p.metadata.Collections[1].Fields[0].Types["string"] = 100
				want = true
			case "different-path":
				p.metadata.Collections[1].Fields[0].Path = `$["plannedBatch"]`
			case "partial":
				p.metadata.Collections[1].FieldsPartial = true
			case "named":
				meta.Question += " in opaque-a"
			case "prose":
				p.metadata.Descriptions = []QuestionDescription{{Text: "Meaning supplied by user"}}
			case "non-field-match":
				meta.Candidates[0].Matches[0].Kind = "identity"
			case "silent-union":
				selected = append(selected, "opaque-b")
				want = true
			case "explicit-union":
				selected = append(selected, "opaque-b")
				meta.Question = "Count specimens across all sources with batch B-12"
			case "tags":
				p.metadata.Collections[1].Tags = []string{"archive"}
			}
			if got := indistinguishableFieldScope(meta, p, selected); got != want {
				t.Fatal(got, want)
			}
		})
	}
}
