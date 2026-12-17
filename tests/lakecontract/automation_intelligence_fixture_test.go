package lakecontract

import (
	"crypto/sha256"
	_ "embed"
	"encoding/json"
	"fmt"
	"testing"
)

//go:embed testdata/automation-intelligence-v1.json
var automationIntelligenceJSON []byte

const automationIntelligenceSHA256 = "e3cfb9d2843640c7dbfd567e0937e32c293f2d04fa22720267b48bc6ee2b697a"

type automationIntelligenceFixture struct {
	Version string `json:"version"`
	Policy  struct {
		MaxClarificationRounds       int `json:"max_clarification_rounds"`
		MaxClarificationChoices      int `json:"max_clarification_choices"`
		RecordOnlyEmbeddingJobs      int `json:"record_only_embedding_jobs"`
		CardinalityOnlyEmbeddingJobs int `json:"cardinality_only_embedding_jobs"`
		UnrelatedSchemaEmbeddingJobs int `json:"unrelated_schema_embedding_jobs"`
	} `json:"policy"`
	Relationships []struct {
		Name           string `json:"name"`
		Kind           string `json:"kind"`
		Expected       string `json:"expected"`
		Clarifications int    `json:"clarifications"`
	} `json:"relationship_cases"`
}

func TestAutomationIntelligenceFixtureFrozen(t *testing.T) {
	if got := fmt.Sprintf("%x", sha256.Sum256(automationIntelligenceJSON)); got != automationIntelligenceSHA256 {
		t.Fatalf("automation fixture changed without versioning: %s", got)
	}
	var fixture automationIntelligenceFixture
	if err := json.Unmarshal(automationIntelligenceJSON, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != "automation-intelligence-v1" ||
		fixture.Policy.MaxClarificationRounds != 1 ||
		fixture.Policy.MaxClarificationChoices != 5 ||
		fixture.Policy.RecordOnlyEmbeddingJobs != 0 ||
		fixture.Policy.CardinalityOnlyEmbeddingJobs != 0 ||
		fixture.Policy.UnrelatedSchemaEmbeddingJobs != 0 {
		t.Fatal("automation policy changed", fixture)
	}
	want := map[string]struct {
		kind, outcome string
		questions     int
	}{
		"direct-uuid-reference":           {"direct", "auto_use", 0},
		"constructed-cpe-reference":       {"constructed", "auto_use", 0},
		"ambiguous-name-prefix":           {"heuristic", "clarify_when_queried", 1},
		"accidental-partial-uuid-overlap": {"direct", "internal_only", 0},
	}
	if len(fixture.Relationships) != len(want) {
		t.Fatal("automation relationship inventory changed")
	}
	for _, relationship := range fixture.Relationships {
		expected, ok := want[relationship.Name]
		if !ok || relationship.Kind != expected.kind || relationship.Expected != expected.outcome ||
			relationship.Clarifications != expected.questions {
			t.Fatal("automation relationship oracle changed", relationship)
		}
		delete(want, relationship.Name)
	}
	if len(want) != 0 {
		t.Fatal("automation relationship cases missing", want)
	}
}
