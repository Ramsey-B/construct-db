package queryspec

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
)

const MaxSelectionRecords = 256
const MaxSelectionBytes = 64 << 10

// RecordSelection is a bounded, complete candidate superset from a protected
// same-snapshot index. It is NOT a logical filter and must never replace the
// original predicate or array witness. Private state cannot survive JSON input.
type RecordSelection struct {
	tenant, collection, uuid string
	snapshot                 int64
	predicate, field         string
	ids                      []string
	queryBinding             string
}

type SelectionCut struct {
	UUID     string
	Snapshot int64
}

func selectionQueryBinding(p Plan, c Catalog, cuts map[string]SelectionCut) string {
	b, err := json.Marshal(struct {
		Plan    Plan
		Catalog Catalog
		Cuts    map[string]SelectionCut
	}{p, c, cuts})
	if err != nil {
		return ""
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// NewQueryRecordSelection is trusted admission for join-propagated supersets.
// Unlike a direct predicate, their meaning depends on every upstream cut, field
// and relationship. The whole admitted query binding must survive recompilation.
func NewQueryRecordSelection(tenant, collection string, p Plan, c Catalog, cuts map[string]SelectionCut, ids []string) (*RecordSelection, error) {
	cut, ok := cuts[collection]
	if !ok || c.Tenant != tenant || p.Version != JoinTreeV1 {
		return nil, ErrPlan
	}
	s, err := newSelectionIDs(tenant, collection, cut.UUID, cut.Snapshot, ids)
	if err != nil {
		return nil, err
	}
	s.queryBinding = selectionQueryBinding(p, c, cuts)
	if s.queryBinding == "" {
		return nil, ErrPlan
	}
	return s, nil
}

func (s *RecordSelection) RecordsForQuery(tenant, collection string, p Plan, c Catalog, cuts map[string]SelectionCut) ([]string, bool) {
	cut, ok := cuts[collection]
	if s == nil || !ok {
		return nil, false
	}
	if s.queryBinding == "" {
		return s.Records(tenant, collection, cut.UUID, cut.Snapshot, p, c.Collections[collection].Fields)
	}
	if s.tenant != tenant || s.collection != collection || s.uuid != cut.UUID || s.snapshot != cut.Snapshot || s.queryBinding != selectionQueryBinding(p, c, cuts) {
		return nil, false
	}
	return append([]string{}, s.ids...), true
}

// NewRecordSelection is for trusted index admission only. Nil ids means a
// verified empty selection, not missing/incomplete index coverage.
func NewRecordSelection(tenant, collection, uuid string, snapshot int64, predicate Predicate, field Field, ids []string) (*RecordSelection, error) {
	if tenant == "" || collection == "" || uuid == "" || snapshot <= 0 || predicate.Side != collection || predicate.Op != OpEqual || len(ids) > MaxSelectionRecords {
		return nil, ErrPlan
	}
	if _, err := PredicateLiteral(field, predicate); err != nil {
		return nil, err
	}
	s, err := newSelectionIDs(tenant, collection, uuid, snapshot, ids)
	if err != nil {
		return nil, err
	}
	p, _ := json.Marshal(predicate)
	f, _ := json.Marshal(field)
	s.predicate, s.field = string(p), string(f)
	return s, nil
}

func newSelectionIDs(tenant, collection, uuid string, snapshot int64, ids []string) (*RecordSelection, error) {
	if tenant == "" || collection == "" || uuid == "" || snapshot <= 0 || len(ids) > MaxSelectionRecords {
		return nil, ErrPlan
	}
	n := 0
	seen := map[string]bool{}
	copyIDs := make([]string, 0, len(ids))
	for _, id := range ids {
		n += len(id)
		if id == "" || n > MaxSelectionBytes {
			return nil, ErrPlan
		}
		if !seen[id] {
			copyIDs = append(copyIDs, id)
			seen[id] = true
		}
	}
	sort.Strings(copyIDs)
	return &RecordSelection{tenant: tenant, collection: collection, uuid: uuid, snapshot: snapshot, ids: copyIDs}, nil
}

// Records fails closed when the immutable cut, field meaning or required
// conjunction changes. Branch-only OR predicates cannot restrict the source.
func (s *RecordSelection) Records(tenant, collection, uuid string, snapshot int64, p Plan, fields map[string]Field) ([]string, bool) {
	if s == nil || s.queryBinding != "" || s.tenant == "" || s.tenant != tenant || s.collection != collection || s.uuid != uuid || s.snapshot != snapshot {
		return nil, false
	}
	for _, pred := range p.Predicates {
		b, _ := json.Marshal(pred)
		f, _ := json.Marshal(fields[pred.Field])
		if string(b) == s.predicate && string(f) == s.field {
			return append([]string{}, s.ids...), true
		}
	}
	return nil, false
}
