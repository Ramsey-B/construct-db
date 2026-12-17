package collectionapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Positional keys copied from one returned group's keys, not a count or rank.
// RawMessage preserves int64 values beyond float64's exact range.
type QuestionGroupKey struct {
	Type  string          `json:"type"`
	State string          `json:"state"`
	Value json.RawMessage `json:"value"`
}

var errFollowUpGroupRequired = errors.New("explicit group selection required")

// Resolve a caller-selected group into the ordinary parent-selection contract.
// This grants no authority and does not assert that the caller's prior query ran.
// The normal metadata/selection/executor guards still validate the resulting plan.
func resolveGroupFollowUp(tenant string, f *QuestionFollowUp) (*QuestionFollowUp, error) {
	if f == nil {
		return nil, nil
	}
	if len(f.Query.Plan.GroupBy) == 0 {
		if len(f.GroupKeys) != 0 {
			return nil, ErrInvalid
		}
		return f, nil
	}
	p := f.Query.Plan
	if (f.DataPolicy != "current" && f.DataPolicy != "previous_snapshot") || p.Version != queryspec.JoinTreeV1 || (p.Mode != "count" && p.Mode != "sum") || p.ValidateShape() != nil || !ValidQueryBindings(jsonprofile.Collection{TenantID: tenant, CollectionID: p.Collection}, f.Query) {
		return nil, ErrInvalid
	}
	if len(f.GroupKeys) == 0 {
		return nil, errFollowUpGroupRequired
	}
	if len(f.GroupKeys) != len(p.GroupBy) {
		return nil, ErrInvalid
	}
	seenFields, seenPredicates := map[string]bool{}, map[string]bool{}
	p.Predicates = append([]queryspec.Predicate{}, p.Predicates...)
	for _, pred := range p.Predicates {
		key, ok := followUpPredicateKey(pred)
		if !ok {
			return nil, ErrInvalid
		}
		seenPredicates[key] = true
	}
	for i, field := range p.GroupBy {
		if field == "" || seenFields[field] {
			return nil, ErrInvalid
		}
		seenFields[field] = true
		pred, err := f.GroupKeys[i].predicate(p.Collection, field)
		if err != nil {
			return nil, err
		}
		key, ok := followUpPredicateKey(pred)
		if !ok {
			return nil, ErrInvalid
		}
		if !seenPredicates[key] {
			p.Predicates = append(p.Predicates, pred)
			seenPredicates[key] = true
		}
	}
	p.Mode, p.SumField, p.GroupBy = "records", "", nil
	if p.ValidateShape() != nil {
		return nil, ErrBudget
	}
	out := *f
	out.Query.Plan, out.GroupKeys = p, nil
	out.groupTypes = map[string]string{}
	for i, field := range f.Query.Plan.GroupBy {
		out.groupTypes[field] = f.GroupKeys[i].Type
	}
	return &out, nil
}

func groupFieldTypeMatches(field jsonprofile.Field, kind string) bool {
	want := kind
	if kind == "integer" {
		want = "number"
		if !field.ExactInt64() {
			return false
		}
	}
	if field.Types[want] < 1 {
		return false
	}
	for typ, n := range field.Types {
		if typ != "null" && typ != want && n > 0 {
			return false
		}
	}
	return true
}

func (k QuestionGroupKey) predicate(collection, field string) (queryspec.Predicate, error) {
	p := queryspec.Predicate{Side: collection, Field: field}
	value := bytes.TrimSpace(k.Value)
	if !json.Valid(value) || (k.Type != "string" && k.Type != "boolean" && k.Type != "integer") {
		return p, ErrInvalid
	}
	if k.State == "missing" || k.State == "null" {
		if !bytes.Equal(value, []byte("null")) {
			return p, ErrInvalid
		}
		p.Op = k.State
		return p, nil
	}
	if k.State != "value" || bytes.Equal(value, []byte("null")) {
		return p, ErrInvalid
	}
	switch k.Type {
	case "string":
		var s string
		if json.Unmarshal(value, &s) != nil {
			return p, ErrInvalid
		}
	case "boolean":
		if !bytes.Equal(value, []byte("true")) && !bytes.Equal(value, []byte("false")) {
			return p, ErrInvalid
		}
	case "integer":
		if _, err := strconv.ParseInt(string(value), 10, 64); err != nil {
			return p, ErrInvalid
		}
	}
	p.Op, p.Value = "eq", append(json.RawMessage(nil), value...)
	return p, nil
}
