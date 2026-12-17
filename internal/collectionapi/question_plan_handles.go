package collectionapi

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/queryspec"
)

type QuestionPlanHandle struct {
	Handle string `json:"handle"`
	ID     string `json:"id"`
}

type QuestionPlanHandles struct {
	Collections []QuestionPlanHandle `json:"collections"`
	Fields      []QuestionPlanHandle `json:"fields"`
	Relations   []QuestionPlanHandle `json:"relations"`
}

type questionPlanHandleSet struct {
	prefix  string
	forward map[string]map[string]string
	reverse map[string]string
}

const questionPlanHandleInstructions = `plan_handles are request-local references for THIS input only.
Every plan output/predicate side must use a supplied c... handle, every plan
field/sum_field/group_by entry a supplied @f... handle, and every selected relationship
a supplied r... handle. Go expands them to immutable IDs before strict validation.
Never use handles as literal predicate values or copy them across requests.

`

func newQuestionPlanHandleSet() (*questionPlanHandleSet, error) {
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	return &questionPlanHandleSet{
		prefix:  hex.EncodeToString(nonce[:]),
		forward: map[string]map[string]string{"c": {}, "f": {}, "r": {}},
		reverse: map[string]string{},
	}, nil
}

func (h *questionPlanHandleSet) add(kind string, ids []string) {
	sort.Strings(ids)
	for _, id := range ids {
		if _, exists := h.forward[kind][id]; exists {
			continue
		}
		prefix := kind
		if kind == "f" {
			prefix = "@f"
		}
		handle := fmt.Sprintf("%s%s_%d", prefix, h.prefix, len(h.forward[kind]))
		h.forward[kind][id] = handle
		h.reverse[handle] = id
	}
}

func (p *preparedQuestion) refreshPlanHandles() error {
	if p.planHandles == nil {
		var err error
		p.planHandles, err = newQuestionPlanHandleSet()
		if err != nil {
			return err
		}
	}
	var collections, fields, relations []string
	for _, collection := range p.metadata.Collections {
		collections = append(collections, collection.Collection)
		for _, field := range collection.Fields {
			fields = append(fields, field.ID)
		}
	}
	for _, relation := range p.metadata.Relations {
		relations = append(relations, relation.ID)
	}
	p.planHandles.add("c", collections)
	p.planHandles.add("f", fields)
	p.planHandles.add("r", relations)
	p.metadata.PlanHandles = p.planHandles.wire()
	return nil
}

func (h *questionPlanHandleSet) wire() *QuestionPlanHandles {
	out := &QuestionPlanHandles{}
	appendKind := func(kind string, target *[]QuestionPlanHandle) {
		ids := make([]string, 0, len(h.forward[kind]))
		for id := range h.forward[kind] {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		for _, id := range ids {
			*target = append(*target, QuestionPlanHandle{Handle: h.forward[kind][id], ID: id})
		}
	}
	appendKind("c", &out.Collections)
	appendKind("f", &out.Fields)
	appendKind("r", &out.Relations)
	return out
}

func planHandle(meta QuestionContext, kind, id string) string {
	if meta.PlanHandles == nil {
		return id
	}
	var values []QuestionPlanHandle
	switch kind {
	case "c":
		values = meta.PlanHandles.Collections
	case "f":
		values = meta.PlanHandles.Fields
	case "r":
		values = meta.PlanHandles.Relations
	}
	for _, value := range values {
		if value.ID == id {
			return value.Handle
		}
	}
	return id
}

func expandPlanHandles(raw []byte, handles *questionPlanHandleSet) ([]byte, error) {
	var err error
	raw, err = canonicalQuestionPlan(raw)
	if err != nil {
		return nil, err
	}
	if handles == nil {
		return raw, nil
	}
	plan, err := queryspec.Decode(raw)
	if err != nil {
		return nil, err
	}
	lookup := func(value, kind string) (string, error) {
		prefix := kind + handles.prefix + "_"
		if kind == "f" {
			prefix = "@f" + handles.prefix + "_"
		}
		if !strings.HasPrefix(value, prefix) {
			return "", queryspec.ErrPlan
		}
		full, ok := handles.reverse[value]
		if !ok {
			return "", queryspec.ErrPlan
		}
		return full, nil
	}
	if plan.Collection, err = lookup(plan.Collection, "c"); err != nil {
		return nil, err
	}
	if plan.Output, err = lookup(plan.Output, "c"); err != nil {
		return nil, err
	}
	for i := range plan.Relations {
		if plan.Relations[i], err = lookup(plan.Relations[i], "r"); err != nil {
			return nil, err
		}
	}
	if plan.SumField != "" {
		if plan.SumField, err = lookup(plan.SumField, "f"); err != nil {
			return nil, err
		}
	}
	for i := range plan.GroupBy {
		if plan.GroupBy[i], err = lookup(plan.GroupBy[i], "f"); err != nil {
			return nil, err
		}
	}
	expandPredicates := func(predicates []queryspec.Predicate) error {
		for i := range predicates {
			if predicates[i].Side, err = lookup(predicates[i].Side, "c"); err != nil {
				return err
			}
			if predicates[i].Field, err = lookup(predicates[i].Field, "f"); err != nil {
				return err
			}
		}
		return nil
	}
	if err = expandPredicates(plan.Predicates); err != nil {
		return nil, err
	}
	for i := range plan.AnyOf {
		if err = expandPredicates(plan.AnyOf[i].Predicates); err != nil {
			return nil, err
		}
	}
	return json.Marshal(plan)
}
