package schemapg

import (
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestRelationshipLiteralRelevanceUsesMeaningAndBindings(t *testing.T) {
	base := schemacatalog.DeclaredRelation{
		ID: "base",
		Definition: schemacatalog.RelationDefinition{
			Description: "software association",
			Left:        schemacatalog.RelationEndpoint{Collection: "assets", Generation: 1},
			Right:       schemacatalog.RelationEndpoint{Collection: "inventory", Generation: 1},
		},
	}
	relevant := base
	relevant.ID = "relevant"
	relevant.Definition.Description = "installed software package inventory"
	relevant.Bindings = []schemacatalog.RelationBinding{{Left: schemacatalog.Reference{Path: []string{"installedPackageName"}, Type: "string"}}}
	terms := []string{"software", "package", "installed"}
	if got, less := relationLiteralRelevance(relevant, terms), relationLiteralRelevance(base, terms); got <= less || got != len("software")+len("package")+len("installed")+3 {
		t.Fatal("literal relevance did not preserve multi-term meaning/binding evidence", got, less)
	}
}

func TestRelationshipRetrievalStrengthPreservesAuthorityAndAssociationOrder(t *testing.T) {
	inferred := func(score float64) schemacatalog.DeclaredRelation {
		return schemacatalog.DeclaredRelation{State: schemacatalog.AutomaticInferredState, Inference: &schemacatalog.InferredSupport{
			Policy: "test-policy", PolicyDigest: strings.Repeat("0", 64), Version: schemacatalog.InferredRelationshipVersion,
			Score: score, MinimumScore: 0.1,
			Features:    schemacatalog.InferredFeatures{Version: schemacatalog.InferredRelationshipVersion, KeyType: "string", MatchedKeys: 1},
			Measurement: schemacatalog.RelationshipMeasurement{LeftSource: "left-cut", RightSource: "right-cut"},
			Meaning:     "statistical_association_not_identity_guarantee",
		}}
	}
	approved := schemacatalog.DeclaredRelation{State: "approved"}
	verified := schemacatalog.DeclaredRelation{State: schemacatalog.AutomaticVerifiedState}
	high, low := inferred(0.9), inferred(0.2)
	if !(relationRetrievalStrength(approved) > relationRetrievalStrength(verified) &&
		relationRetrievalStrength(verified) > relationRetrievalStrength(high) &&
		relationRetrievalStrength(high) > relationRetrievalStrength(low)) {
		t.Fatal("retrieval strength did not preserve authority and measured-association order")
	}
}
