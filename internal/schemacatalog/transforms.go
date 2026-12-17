package schemacatalog

import "strings"

// SegmentKeyV1 is an immutable semantic contract, not executable caller code.
// Exact UTF-8 strings, no normalization; fixed field order and separator-free
// segments make the construction injective for this definition. Prefix/suffix
// are literal data. This is NOT a CPE parser, wildcard matcher or normalizer.
const SegmentKeyV1 = "join_segments_v1"

// DelimiterPrefixV1 extracts the non-empty text before the first registered
// delimiter. It is useful for name-based associations such as ATP-001 -> ATP.
// This is deliberately an association operator, not evidence of membership.
const DelimiterPrefixV1 = "delimiter_prefix_v1"
const SegmentInputBytes = 4096

func copyTransform(t *KeyTransform) *KeyTransform {
	if t == nil {
		return nil
	}
	out := *t
	out.Fields = append([]string{}, t.Fields...)
	return &out
}

type KeyTransform struct {
	Operator  string   `json:"operator"`
	Fields    []string `json:"fields"`
	Separator string   `json:"separator"`
	Prefix    string   `json:"prefix,omitempty"`
	Suffix    string   `json:"suffix,omitempty"`
}

func (t KeyTransform) Validate() error {
	if ValidateLookup(1, t.Fields) != nil || !validText(t.Prefix, 128) || !validText(t.Suffix, 128) {
		return ErrSearch
	}
	if t.Separator != ":" && t.Separator != "/" && t.Separator != "|" && t.Separator != "-" && t.Separator != "_" {
		return ErrSearch
	}
	switch t.Operator {
	case SegmentKeyV1:
		if len(t.Fields) < 1 || len(t.Fields) > 4 {
			return ErrSearch
		}
	case DelimiterPrefixV1:
		if len(t.Fields) != 1 || t.Prefix != "" || t.Suffix != "" {
			return ErrSearch
		}
	default:
		return ErrSearch
	}
	seen := map[string]bool{}
	for _, f := range t.Fields {
		if seen[f] {
			return ErrSearch
		}
		seen[f] = true
	}
	return nil
}

// Evaluate is the engine-independent reference semantics. Nil inputs represent
// missing/null; invalid present inputs refuse even if another input is missing.
func (t KeyTransform) Evaluate(values []*string) (*string, error) {
	if t.Validate() != nil || len(values) != len(t.Fields) {
		return nil, ErrField
	}
	parts := make([]string, len(values))
	missing := false
	for i, v := range values {
		if v == nil {
			missing = true
			continue
		}
		if !validText(*v, SegmentInputBytes) {
			return nil, ErrField
		}
		if t.Operator == SegmentKeyV1 && strings.Contains(*v, t.Separator) {
			return nil, ErrField
		}
		parts[i] = *v
	}
	if missing {
		return nil, nil
	}
	if t.Operator == DelimiterPrefixV1 {
		at := strings.Index(parts[0], t.Separator)
		if at <= 0 || at+len(t.Separator) == len(parts[0]) {
			return nil, ErrField
		}
		out := parts[0][:at]
		return &out, nil
	}
	out := t.Prefix + strings.Join(parts, t.Separator) + t.Suffix
	return &out, nil
}
func KeyFields(field string, t *KeyTransform) []string {
	if t != nil {
		return t.Fields
	}
	return []string{field}
}
func validateKey(field, typ string, t *KeyTransform) error {
	if t == nil {
		return ValidateLookup(1, []string{field})
	}
	if field != "" || typ != "string" {
		return ErrSearch
	}
	return t.Validate()
}
func bindKey(g Generation, field, typ string, t *KeyTransform) (Reference, []Reference, error) {
	if t == nil {
		ref, e := g.Resolve(field)
		if e != nil {
			return ref, nil, e
		}
		if ref.Type != typ {
			return ref, nil, ErrField
		}
		return ref, nil, nil
	}
	refs := []Reference{}
	for _, id := range t.Fields {
		ref, e := g.Resolve(id)
		if e != nil {
			return Reference{}, nil, e
		}
		if ref.Type != "string" || len(ref.ArrayPaths) > 0 {
			return Reference{}, nil, ErrField
		}
		refs = append(refs, ref)
	}
	return Reference{Type: "string"}, refs, nil
}

type RelationSearch struct {
	InferredPolicyDigest  *string  `json:"-"` // trusted host filter; nil = repository admin, empty = disabled
	InferredPolicyDigests []string `json:"-"` // preferred multi-policy host filter; nil falls back to the legacy singular field
	PreferredPeers        []string `json:"-"` // bounded first-page navigation hint; never execution scope or a public cursor
	RelevantTerms         []string `json:"-"` // bounded literal relevance hint; unioned with, never substituted for, the ordinary page
	ExcludedIDs           []string `json:"-"` // bounded internal relevance continuation window; never a public cursor
	Collection            string   `json:"collection"`
	State                 string   `json:"state,omitempty"`
	AfterID               string   `json:"after_id,omitempty"`
	Limit                 int      `json:"limit"`
}
type RelationPage struct {
	Relations       []DeclaredRelation `json:"relations"`
	NextID          string             `json:"next_id,omitempty"`
	ExecutionPolicy string             `json:"execution_policy"`
	Freshness       string             `json:"freshness"`
}

// Overlap alone cannot establish business intent or account scope. This policy
// permits automatic revalidation of a host-approved mapping, not self-approval
// by a model or by a statistical threshold.
const RelationshipExecutionPolicy = "host_policy_then_current_binding_validation_v2"
