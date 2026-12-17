package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/metanav"
	"jsonstorage/internal/schemacatalog"
)

type navigationAblationProtocol struct {
	Version          string `json:"version"`
	Scales           []int  `json:"scales"`
	TopK             int    `json:"top_k"`
	MaxEvidenceBytes int    `json:"max_evidence_bytes"`
	Questions        []struct {
		ID                  string   `json:"id"`
		Question            string   `json:"question"`
		ExpectedCollections []string `json:"expected_collections"`
	} `json:"questions"`
	FieldQuestion struct {
		Question   string `json:"question"`
		Collection string `json:"collection"`
		FieldID    string `json:"field_id"`
	} `json:"field_question"`
	RelationshipQuestion struct {
		From              string   `json:"from"`
		To                string   `json:"to"`
		ExpectedRelations []string `json:"expected_relations"`
	} `json:"relationship_question"`
}

type ablationSemantic struct {
	byQuestion map[string][]metanav.Document
}

func (s ablationSemantic) SearchMetadata(_ context.Context, tenant, query string, limit int) ([]metanav.Hit, metanav.SemanticCoverage, error) {
	var hits []metanav.Hit
	for _, document := range s.byQuestion[query] {
		if document.Tenant == tenant && len(hits) < limit {
			hits = append(hits, metanav.Hit{Document: document, Score: .95, Sources: []metanav.Source{metanav.SemanticSource}})
		}
	}
	return hits, metanav.SemanticReady, nil
}

func TestMetadataNavigationFrozenAblations(t *testing.T) {
	raw, err := os.ReadFile("testdata/navigation-ablation-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var protocol navigationAblationProtocol
	if json.Unmarshal(raw, &protocol) != nil || protocol.Version != "metadata-navigation-ablation-v1" ||
		protocol.TopK != 8 || protocol.MaxEvidenceBytes != 32<<10 {
		t.Fatal("invalid frozen navigation protocol")
	}
	for _, scale := range protocol.Scales {
		t.Run(fmt.Sprintf("%d-collections", scale), func(t *testing.T) {
			documents, semantic := ablationDocuments(t, scale, protocol)
			lexical, err := metanav.NewIndex(documents, nil)
			if err != nil {
				t.Fatal(err)
			}
			hybrid, err := metanav.NewIndex(documents, semantic)
			if err != nil {
				t.Fatal(err)
			}
			lexicalRecall, semanticRecall, hybridRecall, evidenceBytes := 0, 0, 0, 0
			for _, question := range protocol.Questions {
				result, err := lexical.Search(context.Background(), "tenant", question.Question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				if containsCollections(result.Hits, question.ExpectedCollections) {
					lexicalRecall++
				}
				hits, _, err := semantic.SearchMetadata(context.Background(), "tenant", question.Question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				if containsCollections(hits, question.ExpectedCollections) {
					semanticRecall++
				}
				result, err = hybrid.Search(context.Background(), "tenant", question.Question, protocol.TopK)
				if err != nil {
					t.Fatal(err)
				}
				if containsCollections(result.Hits, question.ExpectedCollections) {
					hybridRecall++
				}
				encoded, _ := json.Marshal(result)
				evidenceBytes += len(encoded)
			}
			if lexicalRecall < 1 || semanticRecall != len(protocol.Questions) ||
				hybridRecall != len(protocol.Questions) || evidenceBytes > protocol.MaxEvidenceBytes {
				t.Fatalf("scale=%d lexical=%d semantic=%d hybrid=%d/%d evidence=%d",
					scale, lexicalRecall, semanticRecall, hybridRecall, len(protocol.Questions), evidenceBytes)
			}
			fieldResult, err := lexical.Search(context.Background(), "tenant", protocol.FieldQuestion.Question, protocol.TopK)
			if err != nil || !containsField(fieldResult.Hits, protocol.FieldQuestion.Collection, protocol.FieldQuestion.FieldID) {
				t.Fatalf("field recall failed: hits=%+v err=%v", fieldResult.Hits, err)
			}
			t.Logf("scale=%d collection_recall_at_%d lexical=%d/%d semantic=%d/%d hybrid=%d/%d field_recall=1/1 evidence_bytes=%d",
				scale, protocol.TopK, lexicalRecall, len(protocol.Questions), semanticRecall, len(protocol.Questions),
				hybridRecall, len(protocol.Questions), evidenceBytes)
		})
	}
	assertAblationRelationshipPath(t, protocol)
}

func ablationDocuments(t *testing.T, scale int, protocol navigationAblationProtocol) ([]metanav.Document, ablationSemantic) {
	t.Helper()
	type target struct {
		collection, description string
		fields                  []jsonprofile.Field
	}
	targets := []target{
		{"okta_users", "Directory accounts and lifecycle state.", []jsonprofile.Field{{ID: "okta-status", Path: `$["accountStatus"]`, Types: map[string]int64{"string": 2}}}},
		{"intune_devices", "Managed employee laptops and desktops with security compliance.", []jsonprofile.Field{{ID: "compliance", Path: `$["complianceState"]`, Types: map[string]int64{"string": 2}}}},
		{"identity_accounts", "Workforce identities and authentication factors.", []jsonprofile.Field{{ID: "opaque-mfa", Path: `$["f_013"]`, Types: map[string]int64{"boolean": 2}}}},
		{"jamf_devices", "Apple endpoint asset inventory.", []jsonprofile.Field{{ID: "jamf-state", Path: `$["inventoryState"]`, Types: map[string]int64{"string": 2}}}},
	}
	var documents []metanav.Document
	descriptions := map[string]metanav.Document{}
	for _, target := range targets {
		built, _, err := metanav.Build("tenant", target.collection, target.fields, []metanav.Description{{
			ID: target.collection + "-purpose", Text: target.description, Revision: 1,
		}})
		if err != nil {
			t.Fatal(err)
		}
		documents = append(documents, built...)
		for _, document := range built {
			if document.Semantic {
				descriptions[target.collection] = document
			}
		}
	}
	for i := len(targets); i < scale; i++ {
		collection := fmt.Sprintf("archive_%04d", i)
		built, _, err := metanav.Build("tenant", collection, []jsonprofile.Field{{
			ID: fmt.Sprintf("archive-field-%04d", i), Path: fmt.Sprintf(`$["legacyStatus%04d"]`, i),
			Types: map[string]int64{"string": 1},
		}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		documents = append(documents, built...)
	}
	semantic := ablationSemantic{byQuestion: map[string][]metanav.Document{}}
	for _, question := range protocol.Questions {
		for _, collection := range question.ExpectedCollections {
			semantic.byQuestion[question.Question] = append(semantic.byQuestion[question.Question], descriptions[collection])
		}
	}
	return documents, semantic
}

func containsCollections(hits []metanav.Hit, expected []string) bool {
	found := map[string]bool{}
	for _, hit := range hits {
		found[hit.Document.Collection] = true
	}
	for _, collection := range expected {
		if !found[collection] {
			return false
		}
	}
	return true
}

func containsField(hits []metanav.Hit, collection, field string) bool {
	for _, hit := range hits {
		if hit.Document.Collection == collection && hit.Document.FieldID == field {
			return true
		}
	}
	return false
}

func assertAblationRelationshipPath(t *testing.T, protocol navigationAblationProtocol) {
	t.Helper()
	edge := func(id, left, right string) schemacatalog.DeclaredRelation {
		return schemacatalog.DeclaredRelation{
			ID: id, Revision: 1, State: "approved", Actor: "fixture",
			Definition: schemacatalog.RelationDefinition{
				Left:  schemacatalog.RelationEndpoint{Collection: left, Generation: 1},
				Right: schemacatalog.RelationEndpoint{Collection: right, Generation: 1},
				Pairs: []schemacatalog.RelationPair{{Left: "left-field", Right: "right-field", Type: "string"}},
			},
			Bindings: []schemacatalog.RelationBinding{{
				Left:  schemacatalog.Reference{Path: []string{"left"}, Type: "string"},
				Right: schemacatalog.Reference{Path: []string{"right"}, Type: "string"},
			}},
		}
	}
	relations := []schemacatalog.DeclaredRelation{
		edge("device-installation", "intune_devices", "device_installations"),
		edge("installation-software", "device_installations", "software_catalog"),
	}
	read := func(_ context.Context, _ string, search schemacatalog.RelationSearch) (schemacatalog.RelationPage, error) {
		var matches []schemacatalog.DeclaredRelation
		for _, relation := range relations {
			if (relation.Definition.Left.Collection == search.Collection || relation.Definition.Right.Collection == search.Collection) &&
				relation.ID > search.AfterID {
				matches = append(matches, relation)
			}
		}
		sort.Slice(matches, func(i, j int) bool { return matches[i].ID < matches[j].ID })
		return schemacatalog.RelationPage{Relations: matches, ExecutionPolicy: schemacatalog.RelationshipExecutionPolicy, Freshness: "revalidate_at_execution"}, nil
	}
	result, err := schemacatalog.FindApprovedRelationPaths(context.Background(), "tenant",
		protocol.RelationshipQuestion.From, protocol.RelationshipQuestion.To, 8, read)
	if err != nil || !result.Exhaustive || len(result.Paths) != 1 {
		t.Fatalf("relationship path=%+v err=%v", result, err)
	}
	var got []string
	for _, relation := range result.Paths[0].Relations {
		got = append(got, relation.ID)
	}
	if fmt.Sprint(got) != fmt.Sprint(protocol.RelationshipQuestion.ExpectedRelations) {
		t.Fatalf("relationship recall got=%v want=%v", got, protocol.RelationshipQuestion.ExpectedRelations)
	}
	t.Logf("hybrid_plus_graph approved_path_recall=1/1 edges_read=%d", result.EdgesRead)
}
