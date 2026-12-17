package schemacatalog

import (
	"testing"
	"time"
)

func TestAutomaticRelationshipIdentityAndRecordValidation(t *testing.T) {
	evidence := AutomaticRelationshipEvidence{
		Kind: AutomaticDirect, Format: "uuid", Definition: automaticDefinition(),
		Exact: automaticEvidence(), SemanticStatus: "compatible", Current: true,
	}
	id, err := AutomaticRelationshipID("tenant", evidence)
	if err != nil {
		t.Fatal(err)
	}
	copy := evidence
	copy.Exact.Left.Records++
	other, err := AutomaticRelationshipID("tenant", copy)
	if err != nil || other != id {
		t.Fatal("changing measured evidence changed logical identity", other, err)
	}
	swapped := evidence
	swapped.Definition.Left, swapped.Definition.Right = swapped.Definition.Right, swapped.Definition.Left
	swapped.Definition.Pairs = append([]RelationPair(nil), evidence.Definition.Pairs...)
	swapped.Definition.Pairs[0].Left, swapped.Definition.Pairs[0].Right = swapped.Definition.Pairs[0].Right, swapped.Definition.Pairs[0].Left
	reversed, err := AutomaticRelationshipID("tenant", swapped)
	if err != nil || reversed != id {
		t.Fatal("direct overlap direction created a second identity", reversed, err)
	}
	record := AutomaticRelationshipRecord{
		ID: id, State: "candidate", InputRevision: "sources:a:b",
		Evidence: evidence, UpdatedAt: time.Now(),
	}
	if err = record.Validate("tenant"); err != nil {
		t.Fatal(err)
	}
	record.Revision = 1
	record.State = AutomaticVerifiedState
	record.Decision = AssessAutomaticRelationship("tenant", evidence)
	record.Bindings = []RelationBinding{{}}
	if err = record.Validate("tenant"); err != nil {
		t.Fatal(err)
	}
	record.ID = id[:len(id)-1] + "0"
	if err = record.Validate("tenant"); err == nil {
		t.Fatal("changed automatic relationship identity accepted")
	}
}

func TestAutomaticRelationshipIdentityDoesNotMutateReversedDefinition(t *testing.T) {
	definition := automaticDefinition()
	definition.Left, definition.Right = definition.Right, definition.Left
	definition.Pairs[0].Left, definition.Pairs[0].Right = definition.Pairs[0].Right, definition.Pairs[0].Left
	evidence := AutomaticRelationshipEvidence{Kind: AutomaticDirect, Definition: definition}
	before := evidence.Definition.Pairs[0]
	first, err := AutomaticRelationshipID("tenant", evidence)
	if err != nil {
		t.Fatal(err)
	}
	second, err := AutomaticRelationshipID("tenant", evidence)
	if err != nil || first != second || evidence.Definition.Pairs[0] != before {
		t.Fatal("identity derivation mutated its input or changed across calls", first, second, before, evidence.Definition.Pairs[0], err)
	}
}
