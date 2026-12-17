package schemacatalog

import (
	"context"
	"jsonstorage/internal/jsonprofile"
)

// DiscoveryPublisher atomically replaces private signatures with the schema
// generation. Older catalogs automatically republish from retained evidence.
// This optional port does not force other repositories to implement discovery.
type DiscoveryPublisher interface {
	DiscoveryReady(context.Context, jsonprofile.Collection, int64) (bool, error)
	ReplaceDiscovery(context.Context, int64, jsonprofile.Summary, []jsonprofile.DiscoverySignature) (Generation, error)
}

func (s *Service) publish(ctx context.Context, revision int64, p jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature) (Generation, error) {
	if repo, ok := s.repo.(DiscoveryPublisher); ok {
		if !p.Complete {
			signatures = nil
		}
		return repo.ReplaceDiscovery(ctx, revision, p, signatures)
	}
	return s.repo.Replace(ctx, revision, p)
}

// Relationships are bounded proposals as of explicit catalog generations. They
// never authorize execution and make no assertion about business meaning or
// whether a candidate's catalog is caught up to its latest data snapshot.
type RelationshipSearch struct {
	Generation int64 `json:"generation"`
	Limit      int   `json:"limit"`
}
type RelationshipField struct {
	Collection       string                  `json:"collection"`
	FieldID          string                  `json:"field_id"`
	Path             string                  `json:"path"`
	Generation       int64                   `json:"generation"`
	Source           string                  `json:"source"`
	ArrayAncestors   []string                `json:"array_ancestors,omitempty"`
	Cardinality      jsonprofile.Cardinality `json:"cardinality"`
	DistinctEstimate float64                 `json:"distinct_estimate"`
	Types            map[string]int64        `json:"types"`
	NumberKinds      map[string]int64        `json:"number_kinds,omitempty"`
	Formats          map[string]int64        `json:"formats,omitempty"`
}
type Overlap struct {
	Algorithm        string  `json:"algorithm"`
	Sampled          bool    `json:"sampled"`
	LeftDistinct     int     `json:"left_common_domain_distinct"`
	RightDistinct    int     `json:"right_common_domain_distinct"`
	Matched          int     `json:"matched_common_domain_distinct"`
	LeftContainment  float64 `json:"left_containment_estimate"`
	RightContainment float64 `json:"right_containment_estimate"`
	EnoughSupport    bool    `json:"enough_support"`
}
type RelationshipCandidate struct {
	State      string               `json:"state"`
	Executable bool                 `json:"executable"`
	Left       RelationshipField    `json:"left"`
	Right      RelationshipField    `json:"right"`
	Evidence   Overlap              `json:"evidence"`
	Weight     RelationshipWeight   `json:"weight"`
	Signals    *RelationshipSignals `json:"signals,omitempty"`
}
type RelationshipPage struct {
	DataFreshness string                  `json:"candidate_data_freshness"`
	Multiplicity  string                  `json:"multiplicity"`
	Generation    int64                   `json:"generation"`
	Source        string                  `json:"source"`
	Eligible      bool                    `json:"eligible"`
	Truncated     bool                    `json:"truncated"`
	Coverage      string                  `json:"coverage"`
	RankingScope  string                  `json:"ranking_scope"`
	Candidates    []RelationshipCandidate `json:"candidates"`
}
type RelationshipReader interface {
	Relationships(context.Context, jsonprofile.Collection, string, RelationshipSearch) (RelationshipPage, error)
}

// Compare uses a common strict cutoff, never divides raw intersections of
// independent bottom-k samples. Boundary hashes are excluded when sampled.
// Point estimates have no calibrated confidence interval; hashes can collide.
// Occurrence multiplicity and join fan-out are deliberately not inferred here.
func CompareDiscovery(a, b jsonprofile.DiscoverySignature) (Overlap, error) {
	o := Overlap{Algorithm: "kmv-sha256-64-common-cutoff-v1", Sampled: a.Sampled || b.Sampled}
	if !a.Valid() || !b.Valid() || a.Kind != b.Kind {
		return o, ErrField
	}
	cut := ^uint64(0)
	if a.Sampled {
		cut = a.Hashes[len(a.Hashes)-1]
	}
	if b.Sampled && b.Hashes[len(b.Hashes)-1] < cut {
		cut = b.Hashes[len(b.Hashes)-1]
	}
	left, right := map[uint64]bool{}, map[uint64]bool{}
	for _, h := range a.Hashes {
		if !o.Sampled || h < cut {
			left[h] = true
		}
	}
	for _, h := range b.Hashes {
		if !o.Sampled || h < cut {
			right[h] = true
		}
	}
	o.LeftDistinct, o.RightDistinct = len(left), len(right)
	for h := range left {
		if right[h] {
			o.Matched++
		}
	}
	if len(left) > 0 {
		o.LeftContainment = float64(o.Matched) / float64(len(left))
	}
	if len(right) > 0 {
		o.RightContainment = float64(o.Matched) / float64(len(right))
	}
	o.EnoughSupport = o.LeftDistinct >= jsonprofile.DiscoveryMinimum && o.RightDistinct >= jsonprofile.DiscoveryMinimum && o.Matched >= jsonprofile.DiscoveryMinimum
	return o, nil
}
