package collectionapi

import (
	"context"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

type clarificationMemory struct {
	selection schemacatalog.ClarificationSelection
	found     bool
}

type clarificationMeaning struct {
	questionMeaning
	relation schemacatalog.DeclaredRelation
}

func (m *clarificationMeaning) Relation(context.Context, string, string) (schemacatalog.DeclaredRelation, error) {
	return m.relation, nil
}

func (m *clarificationMemory) GetClarificationSelection(_ context.Context, _, digest, kind string) (schemacatalog.ClarificationSelection, bool, error) {
	if m.selection.QuestionDigest != digest || m.selection.Kind != kind {
		return schemacatalog.ClarificationSelection{}, false, nil
	}
	return m.selection, m.found, nil
}
func (m *clarificationMemory) SaveClarificationSelection(_ context.Context, _ string, selection schemacatalog.ClarificationSelection) error {
	m.selection, m.found = selection, true
	return nil
}

func TestCollectionClarificationChoicesAreBoundedAndDeterministic(t *testing.T) {
	cards := []schemacatalog.CollectionCard{
		{Collection: "devices", Generation: 1},
		{Collection: "device_archive", Generation: 2},
		{Collection: "device_events", Generation: 3},
		{Collection: "device_groups", Generation: 4},
		{Collection: "device_users", Generation: 5},
		{Collection: "device_extra", Generation: 6},
	}
	first := collectionClarificationChoices("Which devices?", cards)
	second := collectionClarificationChoices("Which devices?", cards)
	if len(first) != maxClarificationChoices || len(second) != len(first) {
		t.Fatal(first, second)
	}
	for i := range first {
		if first[i] != second[i] || first[i].ID == "" || first[i].Kind != clarificationSelectCollection {
			t.Fatal(first[i], second[i])
		}
	}
	if got := collectionClarificationChoices("q", cards[:1]); got != nil {
		t.Fatal(got)
	}
}

func TestClarificationResolutionBecomesExplicitScope(t *testing.T) {
	ports, _ := questionFixture(t)
	server := questionServer(t, ports, nil)
	server.options.Collections = collectionSearchFunc(func(_ context.Context, tenant string, search schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		if tenant != "tenant" || search.ExactCollection != "devices" || search.Limit != 1 {
			t.Fatal(tenant, search)
		}
		return schemacatalog.CollectionPage{
			Collections: []schemacatalog.CollectionEntry{{Collection: "devices", Generation: 7}},
			Coverage:    "published_schemas_only", Freshness: "unchecked",
		}, nil
	})
	question := "Show the devices"
	in := QuestionRequest{
		Question: question, Discover: true,
		ClarificationResolution: &QuestionClarificationResolution{
			Kind: clarificationSelectCollection, Collection: "devices",
			ChoiceID: clarificationChoiceID(question, clarificationSelectCollection, "devices"),
		},
	}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &in); err != nil {
		t.Fatal(err)
	}
	if in.Discover || len(in.Scope) != 1 || in.Scope[0].Collection != "devices" {
		t.Fatal(in)
	}
	in.Scope = nil
	in.Discover = true
	in.ClarificationResolution.ChoiceID = clarificationChoiceID(question, clarificationSelectCollection, "users")
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &in); err == nil {
		t.Fatal("forged clarification choice accepted")
	}
}

func TestConfirmedClarificationIsReusedOnlyForCompatibleGeneration(t *testing.T) {
	ports, _ := questionFixture(t)
	server := questionServer(t, ports, nil)
	memory := &clarificationMemory{}
	server.options.ClarificationMemory = memory
	generation := int64(7)
	server.options.Collections = collectionSearchFunc(func(_ context.Context, _ string, search schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{
			Collections: []schemacatalog.CollectionEntry{{Collection: search.ExactCollection, Generation: generation}},
			Coverage:    "published_schemas_only", Freshness: "unchecked",
		}, nil
	})
	question := "Show the devices"
	resolved := QuestionRequest{
		Question: question, Discover: true,
		ClarificationResolution: &QuestionClarificationResolution{
			Kind: clarificationSelectCollection, Collection: "devices",
			ChoiceID: clarificationChoiceID(question, clarificationSelectCollection, "devices"),
		},
	}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &resolved); err != nil {
		t.Fatal(err)
	}
	repeated := QuestionRequest{Question: "  SHOW the   devices ", Discover: true}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &repeated); err != nil {
		t.Fatal(err)
	}
	if repeated.Discover || len(repeated.Scope) != 1 || repeated.Scope[0].Collection != "devices" {
		t.Fatal("compatible confirmed choice repeated instead of resolving", repeated)
	}
	generation++
	stale := QuestionRequest{Question: question, Discover: true}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &stale); err != nil {
		t.Fatal(err)
	}
	if !stale.Discover || len(stale.Scope) != 0 {
		t.Fatal("stale clarification memory bypassed discovery", stale)
	}
}

func TestRelationshipClarificationIsBoundedAndReusable(t *testing.T) {
	relation := func(id, left, right string) QuestionRelation {
		return QuestionRelation{
			ID: id, Revision: 2,
			Definition: schemacatalog.RelationDefinition{
				Left:  schemacatalog.RelationEndpoint{Collection: left, Generation: 1},
				Right: schemacatalog.RelationEndpoint{Collection: right, Generation: 1},
				Pairs: []schemacatalog.RelationPair{{Left: "left", Right: "right", Type: "string"}},
			},
		}
	}
	discovery := discoveryContext{PathRelations: []QuestionRelation{
		relation("device-owner", "devices", "users"),
		relation("device-group", "devices", "groups"),
	}}
	choices := relationClarificationChoices("Who owns ATP?", discovery)
	if len(choices) != 2 || choices[0].RelationID == "" || choices[0].Kind != clarificationSelectRelation {
		t.Fatal(choices)
	}
	ports, _ := questionFixture(t)
	server := questionServer(t, ports, nil)
	memory := &clarificationMemory{}
	selected := discovery.PathRelations[0]
	server.options.Meaning = &clarificationMeaning{relation: schemacatalog.DeclaredRelation{
		ID: selected.ID, Revision: selected.Revision, State: "approved", Definition: selected.Definition,
	}}
	server.options.ClarificationMemory = memory
	server.options.Collections = collectionSearchFunc(func(context.Context, string, schemacatalog.CollectionSearch) (schemacatalog.CollectionPage, error) {
		return schemacatalog.CollectionPage{}, nil
	})
	in := QuestionRequest{
		Question: "Who owns ATP?", Discover: true,
		ClarificationResolution: &QuestionClarificationResolution{
			Kind: clarificationSelectRelation, ChoiceID: choices[0].ID,
			RelationID: choices[0].RelationID, Revision: choices[0].Revision,
		},
	}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &in); err != nil {
		t.Fatal(err)
	}
	if in.Discover || in.PreferredRelation == nil || len(in.Scope) != 2 {
		t.Fatal(in)
	}
	repeated := QuestionRequest{Question: "who OWNS atp?", Discover: true}
	if err := server.resolveQuestionClarification(context.Background(), "tenant", &repeated); err != nil {
		t.Fatal(err)
	}
	if repeated.Discover || repeated.PreferredRelation == nil || repeated.PreferredRelation.ID != selected.ID {
		t.Fatal("confirmed relationship was asked again", repeated)
	}
}
