package schemacatalog

import (
	"context"
	"jsonstorage/internal/jsonprofile"
)

// RelationshipProbe checks actual typed tuples, not retained hashes. It is a
// private host port: no values leave the executor and it grants no join authority.
// A probe can scan the target when no derived index is available. MaxKeys bounds
// the reference domain, NOT the bytes read or the target population.
type RelationshipProbe struct {
	Definition RelationDefinition
	Side       string // left or right: the small/reference side
	MaxKeys    int
}

type RelationshipProbeEvidence struct {
	Method            string `json:"method"`
	Status            string `json:"status"` // exact or domain_limit_exceeded
	Side              string `json:"side"`
	MaxKeys           int    `json:"max_keys"`
	ObservedDistinct  int64  `json:"observed_distinct"` // lower bound when domain_limit_exceeded
	ReferenceDistinct *int64 `json:"reference_distinct"`
	MatchedDistinct   *int64 `json:"matched_distinct"`
	LeftSource        string `json:"left_source"`
	RightSource       string `json:"right_source"`
	Access            string `json:"access"`
	// TargetDistinct is deliberately absent. A membership probe does not
	// measure target cardinality, record coverage, fan-out or business meaning.
}

func (p RelationshipProbe) Validate(tenant string) bool {
	return p.Definition.Validate(tenant) == nil && (p.Side == "left" || p.Side == "right") && p.MaxKeys >= 1 && p.MaxKeys <= 4096
}

type RelationshipProber interface {
	ProbeRelationship(context.Context, jsonprofile.Collection, RelationshipProbe) (RelationshipProbeEvidence, error)
}
