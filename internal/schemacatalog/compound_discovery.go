package schemacatalog

import (
	"context"
	"sort"

	"jsonstorage/internal/jsonprofile"
)

const CompoundFieldBudget = 64

// CompoundField is private metadata. It must not be serialized to callers/models.
type CompoundField struct {
	Field     jsonprofile.Field              `json:"-"`
	Signature jsonprofile.DiscoverySignature `json:"-"`
	// ContextKey is private derived metadata used only to rank a bounded
	// compound hypothesis set. Equal non-empty keys identify compatible field
	// roles without depending on literal field names or exposing the key.
	ContextKey string `json:"-"`
}
type CompoundComponent struct {
	Pair               RelationPair       `json:"pair"`
	Evidence           Overlap            `json:"evidence"`
	Weight             RelationshipWeight `json:"weight"`
	PopulationCoverage float64            `json:"population_coverage"`
}
type CompoundSuggestions struct {
	Algorithm          string              `json:"algorithm"`
	Coverage           string              `json:"coverage"`
	LeftSource         string              `json:"left_source"`
	RightSource        string              `json:"right_source"`
	Truncated          bool                `json:"truncated"`
	EligibleComponents int                 `json:"eligible_components"`
	Components         []CompoundComponent `json:"components"`
	Extensions         [][]RelationPair    `json:"extensions"`
}
type CompoundReader interface {
	CompoundSuggestions(context.Context, jsonprofile.Collection, RelationDefinition) (CompoundSuggestions, error)
}

// SuggestCompound compares only two bounded retrieved metadata pages, not the
// corpus or a global field Cartesian product. Marginal evidence nominates fields;
// only subsequent exact tuple validation can assess an extension. Names, examples
// and provider-specific schemas are deliberately not required.
func SuggestCompound(tenant string, base RelationDefinition, left, right []CompoundField, leftRecords, rightRecords int64) (CompoundSuggestions, error) {
	out := CompoundSuggestions{Algorithm: "bounded_scalar_compound_v1", Coverage: "retrieved_scalar_components_only_not_exhaustive", Components: []CompoundComponent{}, Extensions: [][]RelationPair{}}
	if base.Validate(tenant) != nil || len(base.Pairs) >= 4 || len(left) > CompoundFieldBudget || len(right) > CompoundFieldBudget || leftRecords < 0 || rightRecords < 0 {
		return out, ErrSearch
	}
	if base.KeyMode != "" {
		return out, ErrField
	}
	usedL, usedR := map[string]bool{}, map[string]bool{}
	for _, p := range base.Pairs {
		for _, id := range KeyFields(p.Left, p.LeftTransform) {
			usedL[id] = true
		}
		for _, id := range KeyFields(p.Right, p.RightTransform) {
			usedR[id] = true
		}
	}
	for _, side := range [][]CompoundField{left, right} {
		seen := map[string]bool{}
		for _, f := range side {
			if !f.Signature.Valid() || f.Field.ID != f.Signature.FieldID || seen[f.Field.ID] {
				return out, ErrNotReady
			}
			seen[f.Field.ID] = true
		}
	}
	type rankedComponent struct {
		CompoundComponent
		contextAligned bool
	}
	var candidates []rankedComponent
	coverage := func(f jsonprofile.Field, records int64) float64 {
		if records == 0 {
			return 0
		}
		n := f.Types["string"] + f.Types["number"]
		if n < 0 || n > records {
			return 0
		}
		return float64(n) / float64(records)
	}
	for _, l := range left {
		if usedL[l.Field.ID] || len(l.Field.ArrayAncestors) > 0 || !l.Signature.ProbeEligible() {
			continue
		}
		for _, r := range right {
			if usedR[r.Field.ID] || len(r.Field.ArrayAncestors) > 0 || !r.Signature.ProbeEligible() || l.Signature.Kind != r.Signature.Kind {
				continue
			}
			o, err := CompareDiscovery(l.Signature, r.Signature)
			if err != nil {
				return out, err
			}
			// Weak scope evidence is allowed here, not in global standalone
			// discovery. Neither this threshold nor the weight grants authority.
			if o.Matched < 2 || max(o.LeftContainment, o.RightContainment) < 0.5 {
				continue
			}
			w, err := WeightDiscovery(o)
			if err != nil {
				return out, err
			}
			candidates = append(candidates, rankedComponent{
				CompoundComponent: CompoundComponent{Pair: RelationPair{Left: l.Field.ID, Right: r.Field.ID, Type: l.Signature.Kind}, Evidence: o, Weight: w, PopulationCoverage: coverage(l.Field, leftRecords) * coverage(r.Field, rightRecords)},
				contextAligned:    l.ContextKey != "" && l.ContextKey == r.ContextKey,
			})
		}
	}
	tieLess := func(a, b rankedComponent) bool {
		if a.Pair.Left != b.Pair.Left {
			return a.Pair.Left < b.Pair.Left
		}
		return a.Pair.Right < b.Pair.Right
	}
	contextLess := func(a, b rankedComponent) bool {
		if a.contextAligned != b.contextAligned {
			return a.contextAligned
		}
		// Scope-first heuristic: prefer fully populated contained small domains
		// over large incidental numeric domains. This is NOT the global key rank
		// or a calibrated probability. Tuple validation must reject status traps.
		if a.PopulationCoverage != b.PopulationCoverage {
			return a.PopulationCoverage > b.PopulationCoverage
		}
		if a.Weight.Containment != b.Weight.Containment {
			return a.Weight.Containment > b.Weight.Containment
		}
		if a.Evidence.Sampled != b.Evidence.Sampled {
			return !a.Evidence.Sampled
		}
		if a.Evidence.Matched != b.Evidence.Matched {
			return a.Evidence.Matched < b.Evidence.Matched
		}
		return tieLess(a, b)
	}
	coverageLess := func(a, b rankedComponent) bool {
		if a.PopulationCoverage != b.PopulationCoverage {
			return a.PopulationCoverage > b.PopulationCoverage
		}
		if a.Weight.Score != b.Weight.Score {
			return a.Weight.Score > b.Weight.Score
		}
		if a.contextAligned != b.contextAligned {
			return a.contextAligned
		}
		return tieLess(a, b)
	}
	supportLess := func(a, b rankedComponent) bool {
		if a.Weight.Score != b.Weight.Score {
			return a.Weight.Score > b.Weight.Score
		}
		if a.PopulationCoverage != b.PopulationCoverage {
			return a.PopulationCoverage > b.PopulationCoverage
		}
		if a.contextAligned != b.contextAligned {
			return a.contextAligned
		}
		return tieLess(a, b)
	}
	out.EligibleComponents = len(candidates)
	// Fill the three-component validation budget round-robin from independent
	// context, population and statistical-support ranks. Literal leaf-name
	// agreement is useful evidence but cannot crowd differently named fields out
	// of every slot. This is nomination diversity, not relationship authority.
	lanes := make([][]rankedComponent, 0, 3)
	for _, less := range []func(rankedComponent, rankedComponent) bool{contextLess, coverageLess, supportLess} {
		lane := append([]rankedComponent(nil), candidates...)
		sort.Slice(lane, func(i, j int) bool { return less(lane[i], lane[j]) })
		lanes = append(lanes, lane)
	}
	selected := make([]rankedComponent, 0, min(3, len(candidates)))
	seen := map[string]bool{}
	for rank := 0; len(selected) < cap(selected) && rank < len(candidates); rank++ {
		for _, lane := range lanes {
			candidate := lane[rank]
			key := candidate.Pair.Left + "\x00" + candidate.Pair.Right
			if seen[key] {
				continue
			}
			seen[key] = true
			selected = append(selected, candidate)
			if len(selected) == cap(selected) {
				break
			}
		}
	}
	sort.Slice(selected, func(i, j int) bool { return contextLess(selected[i], selected[j]) })
	// Three nominated components yield at most seven subsets, including a
	// three-field extension. Conflicting alternatives stay visible; incompatible
	// combinations are omitted rather than inventing duplicate key components.
	if len(candidates) > 3 {
		out.Truncated = true
	}
	candidates = selected
	for _, candidate := range candidates {
		out.Components = append(out.Components, candidate.CompoundComponent)
	}
	for size := 1; size <= min(3, 4-len(base.Pairs)); size++ {
		for mask := 1; mask < (1 << len(candidates)); mask++ {
			ext := []RelationPair{}
			for i, c := range candidates {
				if mask&(1<<i) != 0 {
					ext = append(ext, c.CompoundComponent.Pair)
				}
			}
			if len(ext) != size {
				continue
			}
			d := base
			d.Pairs = append(append([]RelationPair{}, base.Pairs...), ext...)
			if d.Validate(tenant) == nil {
				out.Extensions = append(out.Extensions, ext)
			}
		}
	}
	return out, nil
}
