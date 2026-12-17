package schemacatalog

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"strings"
	"time"
)

const AutomaticRelationshipVersion = "automatic-relationship-v1"

type AutomaticRelationshipRecord struct {
	ID            string                        `json:"id"`
	Revision      int64                         `json:"revision"`
	State         string                        `json:"state"` // candidate, system_verified, system_inferred, internal_only, clarify_when_queried
	InputRevision string                        `json:"input_revision"`
	Evidence      AutomaticRelationshipEvidence `json:"evidence"`
	Decision      AutomaticRelationshipDecision `json:"decision"`
	Bindings      []RelationBinding             `json:"bindings,omitempty"`
	UpdatedAt     time.Time                     `json:"updated_at"`
}

type AutomaticRelationshipPage struct {
	Relations []AutomaticRelationshipRecord `json:"relations"`
	NextID    string                        `json:"next_id,omitempty"`
}

type AutomaticRelationshipStore interface {
	UpsertAutomaticCandidate(context.Context, string, AutomaticRelationshipRecord) (AutomaticRelationshipRecord, bool, error)
	SaveAutomaticDecision(context.Context, string, int64, AutomaticRelationshipRecord) (AutomaticRelationshipRecord, error)
	GetAutomaticRelationships(context.Context, string, []string) ([]AutomaticRelationshipRecord, error)
	ListAutomaticRelationships(context.Context, string, string, string, int) (AutomaticRelationshipPage, error)
	FindAutomaticRelationshipHint(context.Context, string, string, string) (AutomaticRelationshipRecord, bool, error)
}

// AutomaticRelationshipCandidateReader separates pending validation inputs from
// the last executable decision. Stores that implement it can refresh evidence
// without removing a usable inferred edge from readers while validation runs.
// Callers must fall back to GetAutomaticRelationships for older adapters.
type AutomaticRelationshipCandidateReader interface {
	GetAutomaticRelationshipCandidates(context.Context, string, []string) ([]AutomaticRelationshipRecord, error)
}

// AutomaticRelationshipStrengtheningStore atomically replaces an executable
// sketch decision only when the exact revision/input that was strengthened is
// still current. A source refresh pending beside it makes the CAS fail rather
// than allowing old exact evidence to overwrite newer work.
type AutomaticRelationshipStrengtheningStore interface {
	SaveAutomaticStrengthening(context.Context, string, int64, string, AutomaticRelationshipRecord) (AutomaticRelationshipRecord, error)
}

func canonicalizeDirectDefinition(def RelationDefinition) RelationDefinition {
	swap := def.Left.Collection > def.Right.Collection
	if !swap && def.Left.Collection == def.Right.Collection && len(def.Pairs) > 0 {
		swap = def.Pairs[0].Left > def.Pairs[0].Right
	}
	if !swap {
		return def
	}
	// RelationDefinition is passed by value, but Pairs is a slice. Copy it before
	// canonicalization so deriving an identity cannot rewrite the caller's
	// definition and make a second identity calculation produce a different ID.
	def.Pairs = append([]RelationPair(nil), def.Pairs...)
	def.Left, def.Right = def.Right, def.Left
	for i := range def.Pairs {
		def.Pairs[i].Left, def.Pairs[i].Right = def.Pairs[i].Right, def.Pairs[i].Left
		def.Pairs[i].LeftTransform, def.Pairs[i].RightTransform = def.Pairs[i].RightTransform, def.Pairs[i].LeftTransform
	}
	return def
}

func AutomaticRelationshipID(tenant string, evidence AutomaticRelationshipEvidence) (string, error) {
	definition := evidence.Definition
	if evidence.Kind == AutomaticDirect {
		definition = canonicalizeDirectDefinition(definition)
	}
	definition.Left.Generation, definition.Right.Generation = 1, 1
	definition.Description = ""
	if definition.Validate(tenant) != nil || (evidence.Kind != AutomaticDirect && evidence.Kind != AutomaticConstructed && evidence.Kind != AutomaticHeuristic) ||
		evidence.Exploration != nil && !evidence.Exploration.Valid() {
		return "", ErrSearch
	}
	raw, err := json.Marshal(struct {
		Version    string
		Tenant     string
		Kind       string
		Definition RelationDefinition
	}{AutomaticRelationshipVersion, tenant, evidence.Kind, definition})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "auto." + hex.EncodeToString(sum[:]), nil
}

func (r AutomaticRelationshipRecord) Validate(tenant string) error {
	if !strings.HasPrefix(r.ID, "auto.") || len(r.ID) != 69 || r.Revision < 0 ||
		r.InputRevision == "" || len(r.InputRevision) > 4096 || r.Evidence.Definition.Validate(tenant) != nil ||
		r.Evidence.Statistical != nil && !r.Evidence.Statistical.Valid() {
		return ErrSearch
	}
	expected, err := AutomaticRelationshipID(tenant, r.Evidence)
	if err != nil || expected != r.ID {
		return ErrSearch
	}
	switch r.State {
	case "candidate":
		if r.Decision.Outcome != "" || len(r.Bindings) != 0 || r.Evidence.Strengthening != nil {
			return ErrSearch
		}
	case AutomaticVerifiedState:
		if r.Decision.Outcome != AutomaticUse || len(r.Bindings) != len(r.Evidence.Definition.Pairs) || r.Evidence.Strengthening != nil {
			return ErrSearch
		}
	case AutomaticInferredState:
		if r.Decision.Outcome != AutomaticUse || len(r.Bindings) != len(r.Evidence.Definition.Pairs) || r.Evidence.Inference == nil || !r.Evidence.Inference.Valid() {
			return ErrSearch
		}
		if r.Evidence.Inference.Version == SketchInferredRelationshipVersion && (r.Evidence.Statistical == nil || !reflect.DeepEqual(r.Evidence.Statistical, r.Evidence.Inference.Statistical) || r.Evidence.Exact.Valid()) {
			return ErrSearch
		}
		if r.Evidence.Strengthening != nil && (r.Evidence.Inference.Version != SketchInferredRelationshipVersion ||
			r.Evidence.Strengthening.Outcome != ExactStrengtheningConfirmed ||
			!r.Evidence.Strengthening.Valid(tenant, r.Evidence.Definition, r.Evidence.Format, *r.Evidence.Inference)) {
			return ErrSearch
		}
		if r.Evidence.Inference.Version == SketchInferredRelationshipVersion && r.Evidence.Inference.Features.IdentifierFormat != r.Evidence.Format {
			return ErrSearch
		}
		if r.Evidence.Inference.Version == CompoundInferredRelationshipVersion && !ValidCompoundInference(tenant, r.Evidence) || r.Evidence.Inference.Version != CompoundInferredRelationshipVersion && r.Evidence.Refinement != nil {
			return ErrSearch
		}
		if r.Evidence.Inference.Version == ConstructedInferredRelationshipVersion &&
			(r.Evidence.Kind != AutomaticConstructed || r.Evidence.Exploration == nil || !r.Evidence.Exploration.Valid()) {
			return ErrSearch
		}
	case AutomaticInternal, AutomaticClarify:
		if r.Decision.Outcome != r.State || len(r.Bindings) != 0 {
			return ErrSearch
		}
		if r.Evidence.Strengthening != nil && (r.State != AutomaticInternal || r.Evidence.Inference == nil || r.Evidence.Inference.Version != SketchInferredRelationshipVersion ||
			r.Evidence.Strengthening.Outcome != ExactStrengtheningVetoed ||
			!r.Evidence.Strengthening.Valid(tenant, r.Evidence.Definition, r.Evidence.Format, *r.Evidence.Inference)) {
			return ErrSearch
		}
	default:
		return ErrSearch
	}
	return nil
}
