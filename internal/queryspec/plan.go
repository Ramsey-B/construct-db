// Package queryspec defines engine-independent logical query proposals.
package queryspec

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

var ErrPlan = errors.New("unsupported or invalid query plan")

const JoinTreeV1 = "join_tree_v1"

const (
	OpEqual    = "eq"
	OpNotEqual = "ne"
	OpGreater  = "gt"
	OpLess     = "lt"
	OpNull     = "null"
	OpMissing  = "missing"
	OpNotNull  = "not_null"
	OpContains = "contains"
	OpPrefix   = "prefix"
)

// NullaryPredicate reports operators whose value is represented by the field's
// presence state rather than a caller-supplied literal.
func NullaryPredicate(op string) bool {
	return op == OpNull || op == OpMissing || op == OpNotNull
}

// Capability of the current tree compiler/cut protocol, shared with planners.
const MaxTreeCollections = 16

// Bound compiler expansion independently of stored data and output budgets.
// Each OR branch constructs one witness relation per node. Keep the former
// eight-node/eight-branch work envelope while allowing wider, narrower-OR trees.
const MaxTreeBranchNodes = 64

func (p Plan) WithinGraphBudget() bool {
	return p.Version != JoinTreeV1 || (len(p.Relations)+1)*max(1, len(p.AnyOf)) <= MaxTreeBranchNodes
}

type FilterBranch struct {
	Predicates []Predicate `json:"predicates"`
}

type Predicate struct {
	Side  string          `json:"side"`
	Field string          `json:"field"`
	Op    string          `json:"op"`
	Value json.RawMessage `json:"value,omitempty"`
}

// RecordOrder applies to bounded record pages. An empty field orders storage IDs.
// Null and missing values sort last; IDs break ties in ascending byte order.
type RecordOrder struct {
	Field string `json:"field,omitempty"`
	Desc  bool   `json:"desc,omitempty"`
}

// MatchCount reserves the zero value for an absent property. Reject
// explicit zero and null even for embedded plans that are decoded and
// re-encoded before validation (e.g. model proposals and snapshot edits).
type MatchCount int64

func (m *MatchCount) UnmarshalJSON(raw []byte) error {
	var n int64
	if json.Unmarshal(raw, &n) != nil || n < 1 {
		return ErrPlan
	}
	*m = MatchCount(n)
	return nil
}

type Plan struct {
	// ArrayMatches counts qualifying positions on one output array before
	// deduplicating parents. Absence keeps normal existential semantics.
	ArrayMatches MatchCount     `json:"array_matches,omitempty"`
	OrderBy      *RecordOrder   `json:"order_by,omitempty"`
	Version      string         `json:"version,omitempty"`
	Relations    []string       `json:"relations,omitempty"`
	AnyOf        []FilterBranch `json:"any_of,omitempty"`
	Collection   string         `json:"collection"`
	Relation     string         `json:"relation,omitempty"`
	Output       string         `json:"output"`
	Mode         string         `json:"mode"`
	SumField     string         `json:"sum_field,omitempty"`
	GroupBy      []string       `json:"group_by,omitempty"`
	Predicates   []Predicate    `json:"predicates,omitempty"`
}
type Limits struct {
	Rows  int `json:"rows"`
	Bytes int `json:"bytes"`
}

// ReferencedFields bounds catalog lookup to the IDs used by this proposal.
// This is not semantic validation: the executor still checks types/operators.
func (p Plan) ReferencedFields() ([]string, error) {
	if p.ValidateShape() != nil {
		return nil, ErrPlan
	}
	seen := map[string]bool{}
	ids := []string{}
	add := func(id string) {
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if p.OrderBy != nil && p.OrderBy.Field != "" {
		add(p.OrderBy.Field)
	}
	for _, pred := range p.Predicates {
		add(pred.Field)
	}
	for _, branch := range p.AnyOf {
		for _, pred := range branch.Predicates {
			add(pred.Field)
		}
	}
	for _, id := range p.GroupBy {
		add(id)
	}
	if p.SumField != "" {
		add(p.SumField)
	}
	return ids, nil
}

// ValidateShape bounds work independently of any execution engine. Tree plans
// use collection IDs as predicate sides/output; legacy plans retain left/right.
func (p Plan) ValidateShape() error {
	if p.ArrayMatches != 0 && (p.ArrayMatches < 0 || p.Version != JoinTreeV1 || len(p.Predicates) == 0 || len(p.AnyOf) > 0) {
		return ErrPlan
	}
	if p.OrderBy != nil && (p.Version != JoinTreeV1 || p.Mode != "records" || len(p.GroupBy) != 0 || p.SumField != "" || len(p.OrderBy.Field) > 256) {
		return ErrPlan
	}
	if len(p.Predicates) > 16 || len(p.GroupBy) > 4 {
		return ErrPlan
	}
	if p.Version == "" {
		if len(p.Relations) != 0 || len(p.AnyOf) != 0 {
			return ErrPlan
		}
		return nil
	}
	if p.Version != JoinTreeV1 || p.Relation != "" || p.Collection == "" || p.Output != p.Collection || len(p.Relations) > MaxTreeCollections-1 || len(p.AnyOf) > 8 {
		return ErrPlan
	}
	seen := map[string]bool{}
	for _, id := range p.Relations {
		if id == "" || seen[id] {
			return ErrPlan
		}
		seen[id] = true
	}
	n := len(p.Predicates)
	for _, b := range p.AnyOf {
		if len(b.Predicates) < 1 || len(b.Predicates) > 16 {
			return ErrPlan
		}
		n += len(b.Predicates)
	}
	if n > 64 {
		return ErrPlan
	}
	return nil
}

// Decode rejects duplicate keys and case-folded aliases before typed decoding.
// Validation of semantic IDs/types/capabilities remains the executor's job.
func Decode(b []byte) (Plan, error) {
	var p Plan
	if len(b) > 16384 || !utf8.Valid(b) || !json.Valid(b) || !strings.HasPrefix(strings.TrimSpace(string(b)), "{") {
		return p, ErrPlan
	}
	profile, _ := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: "plan", CollectionID: "plan"}, Slice: "plan", Snapshot: "plan"}, jsonprofile.DefaultLimits())
	if profile.Observe(b) != nil || !profile.Summary().Complete {
		return p, ErrPlan
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(b, &object) != nil {
		return p, ErrPlan
	}
	allowed := map[string]bool{"array_matches": true, "order_by": true, "version": true, "relations": true, "any_of": true, "collection": true, "relation": true, "output": true, "mode": true, "sum_field": true, "predicates": true, "group_by": true}
	for k := range object {
		if !allowed[k] {
			return p, ErrPlan
		}
	}
	if v, ok := object["order_by"]; ok {
		var order map[string]json.RawMessage
		if json.Unmarshal(v, &order) != nil || order == nil {
			return p, ErrPlan
		}
		for k := range order {
			if k != "field" && k != "desc" {
				return p, ErrPlan
			}
		}
	}
	if v, ok := object["any_of"]; ok {
		var branches []map[string]json.RawMessage
		if json.Unmarshal(v, &branches) != nil {
			return p, ErrPlan
		}
		for _, branch := range branches {
			if len(branch) != 1 || branch["predicates"] == nil {
				return p, ErrPlan
			}
			var predicates []map[string]json.RawMessage
			if json.Unmarshal(branch["predicates"], &predicates) != nil {
				return p, ErrPlan
			}
			for _, pred := range predicates {
				for k := range pred {
					if k != "side" && k != "field" && k != "op" && k != "value" {
						return p, ErrPlan
					}
				}
			}
		}
	}
	if v, ok := object["predicates"]; ok {
		var items []map[string]json.RawMessage
		if json.Unmarshal(v, &items) != nil || len(items) > 16 {
			return p, ErrPlan
		}
		for _, item := range items {
			for k := range item {
				if k != "side" && k != "field" && k != "op" && k != "value" {
					return p, ErrPlan
				}
			}
		}
	}
	if json.Unmarshal(b, &p) != nil {
		return Plan{}, ErrPlan
	}
	if p.ValidateShape() != nil {
		return Plan{}, ErrPlan
	}
	return p, nil
}
