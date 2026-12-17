package collectionapi

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// ErrSchemaChanged identifies an incompatible referenced field contract, either
// observed in metadata or detected by the executor on its captured records.
// It is distinct from authority/integrity failures and permits a bounded replan.
var ErrSchemaChanged = fmt.Errorf("query field contract changed: %w", ErrConflict)

var errQuestionSchemaChanged = ErrSchemaChanged

func (s *Server) executeCompatibleQuestion(ctx context.Context, tenant string, prepared *preparedQuestion, original Query, checkMeaning func() error) (Result, Query, error) {
	var last error
	q := original
	var failedQuery *Query
	usedRelations := questionUsedRelations(original.Plan, prepared)
	usesInferred := false
	for _, rel := range usedRelations {
		usesInferred = usesInferred || rel.Origin == schemacatalog.AutomaticInferredState
	}
	for attempt := 0; attempt < 3; attempt++ {
		if err := ctx.Err(); err != nil {
			return Result{}, q, err
		}
		if err := checkMeaning(); err != nil {
			return Result{}, q, err
		}
		// Never adopt a different relationship definition implicitly. The storage
		// executor also revalidates approved relationships against its captured cut.
		for i, rel := range usedRelations {
			current, err := s.options.Meaning.Relation(ctx, tenant, rel.ID)
			if err != nil {
				if rel.Origin == schemacatalog.AutomaticInferredState && (errors.Is(err, ErrMissing) || errors.Is(err, schemacatalog.ErrNotFound)) {
					return Result{}, q, errQuestionSchemaChanged
				}
				return Result{}, q, err
			}
			if compatibleInferredRelation(rel, current) {
				refreshed := questionRelation(current)
				prepared.relations[rel.ID] = refreshed
				usedRelations[i] = refreshed
				continue
			}
			if !schemacatalog.ExecutableRelationState(current.State) || current.Revision != rel.Revision || !reflect.DeepEqual(questionRelation(current), rel) {
				if rel.Origin == schemacatalog.AutomaticInferredState {
					return Result{}, q, errQuestionSchemaChanged
				}
				return Result{}, q, ErrConflict
			}
		}
		var err error
		q, err = s.rebindQuestion(ctx, tenant, prepared, original)
		if err == nil {
			if failedQuery != nil && errors.Is(last, ErrConflict) && reflect.DeepEqual(*failedQuery, q) {
				return Result{}, q, last
			}
			var result Result
			result, err = s.executor.Execute(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: q.Plan.Collection}, q)
			if usesInferred && errors.Is(err, ErrMissing) {
				return Result{}, q, errQuestionSchemaChanged
			}
			// Preserve existing small-result/aggregate contracts. Only an oversized
			// raw-record answer falls back to a protected page, without inference.
			if errors.Is(err, ErrBudget) && q.Plan.Mode == "records" && len(q.Plan.GroupBy) == 0 {
				if pager, ok := s.executor.(RecordPager); ok {
					var page RecordPage
					page, err = pager.StartRecordPage(ctx, jsonprofile.Collection{TenantID: tenant, CollectionID: q.Plan.Collection}, q)
					if err == nil {
						result = Result{Page: &page}
					}
				}
			}
			if err == nil {
				return result, q, nil
			}
			copy := q
			failedQuery = &copy
		}
		if errors.Is(err, errQuestionSchemaChanged) || !errors.Is(err, ErrConflict) {
			return Result{}, q, err
		}
		last = err
		// Retry metadata publication races immediately. Never sleep for profiling.
	}
	return Result{}, q, last
}

// A data-only publication may revalidate the same inferred mapping. Ignore its
// moving revision, endpoint generations and measured support, but preserve the
// policy digest and every executable collection/field/transform/binding.
func compatibleInferredRelation(expected QuestionRelation, current schemacatalog.DeclaredRelation) bool {
	if expected.Origin != schemacatalog.AutomaticInferredState || current.State != schemacatalog.AutomaticInferredState || expected.ID != current.ID {
		return false
	}
	actual := questionRelation(current)
	if expected.Inference == nil || actual.Inference == nil || expected.Inference.PolicyDigest == "" || expected.Inference.PolicyDigest != actual.Inference.PolicyDigest {
		return false
	}
	expected.Revision, actual.Revision = 0, 0
	expected.Definition.Left.Generation, actual.Definition.Left.Generation = 0, 0
	expected.Definition.Right.Generation, actual.Definition.Right.Generation = 0, 0
	expected.Inference, actual.Inference = nil, nil
	return reflect.DeepEqual(expected, actual)
}

func questionUsedRelations(p queryspec.Plan, prepared *preparedQuestion) []QuestionRelation {
	ids := p.Relations
	if p.Relation != "" {
		ids = []string{p.Relation}
	}
	out := make([]QuestionRelation, 0, len(ids))
	for _, id := range ids {
		out = append(out, prepared.relations[id])
	}
	return out
}

// References include all filter branches, aggregate/group fields, compound keys
// and every input of an approved transform. Other fields cannot invalidate a plan.
func questionReferences(p queryspec.Plan, prepared *preparedQuestion) map[string]map[string]bool {
	refs := map[string]map[string]bool{p.Collection: {}}
	add := func(col, id string) {
		if refs[col] == nil {
			refs[col] = map[string]bool{}
		}
		if id != "" {
			refs[col][id] = true
		}
	}
	right := ""
	for _, rel := range questionUsedRelations(p, prepared) {
		d := rel.Definition
		right = d.Right.Collection
		add(d.Left.Collection, "")
		add(d.Right.Collection, "")
		for _, pair := range d.Pairs {
			for _, id := range schemacatalog.KeyFields(pair.Left, pair.LeftTransform) {
				add(d.Left.Collection, id)
			}
			for _, id := range schemacatalog.KeyFields(pair.Right, pair.RightTransform) {
				add(d.Right.Collection, id)
			}
		}
	}
	collection := func(side string) string {
		if p.Version == queryspec.JoinTreeV1 {
			return side
		}
		if side == "right" {
			return right
		}
		return p.Collection
	}
	for _, id := range append(append([]string{}, p.GroupBy...), p.SumField) {
		add(collection(p.Output), id)
	}
	for _, pred := range p.Predicates {
		add(collection(pred.Side), pred.Field)
	}
	for _, branch := range p.AnyOf {
		for _, pred := range branch.Predicates {
			add(collection(pred.Side), pred.Field)
		}
	}
	return refs
}

func (s *Server) rebindQuestion(ctx context.Context, tenant string, prepared *preparedQuestion, original Query) (Query, error) {
	schemas := make(map[string]Schema, len(prepared.schemas))
	for col, old := range prepared.schemas {
		schemas[col] = old
	}
	for col, ids := range questionReferences(original.Plan, prepared) {
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: col}
		fresh, err := s.readyQuestionSchema(ctx, c, prepared.scopes[col].After)
		if err != nil {
			return original, err
		}
		if fresh.State != "ready" || !fresh.Complete || fresh.Generation < 1 {
			return original, ErrNotReady
		}
		old := prepared.schemas[col]
		if old.Generation != fresh.Generation || old.Source != fresh.Source {
			for _, collection := range prepared.metadata.Collections {
				if collection.Collection != col {
					continue
				}
				for _, field := range collection.Fields {
					if !ids[field.ID] {
						continue
					}
					current, err := s.currentQuestionField(ctx, c, fresh, field.ID)
					if err != nil {
						return original, err
					}
					if !compatibleQuestionField(field, current) {
						return original, errQuestionSchemaChanged
					}
				}
			}
			// Relationship keys not exposed to the model (partial navigation) are
			// checked by the executor against the still-approved definition/types.
		}
		schemas[col] = fresh
	}
	p := original.Plan
	scope := QuestionRequest{Limits: original.Limits}
	// Keep deterministic collection ordering from the original prepared context.
	for _, col := range prepared.metadata.Collections {
		scope.Scope = append(scope.Scope, prepared.scopes[col.Collection])
	}
	q, ok := bindQuestionPlan(&p, scope, schemas, prepared.scopes, prepared.fields, prepared.relations, prepared.metadata)
	if !ok {
		return original, ErrInvalid
	}
	return q, nil
}

func (s *Server) currentQuestionField(ctx context.Context, c jsonprofile.Collection, header Schema, id string) (jsonprofile.Field, error) {
	var page FieldPage
	var err error
	// Reuse bounded full pages for compact schemas; exact lookup handles wide
	// collections without an unbounded scan or materializing the entire catalog.
	key := questionCacheKey{Collection: c, Search: FieldSearch{Generation: header.Generation, Limit: 64}}
	var cached bool
	if s.questionCache != nil {
		page, cached = s.questionCache.get(key)
	}
	if !cached {
		if lookup, ok := s.catalog.(FieldLookup); ok {
			page, err = lookup.FieldByID(ctx, c, header.Generation, id)
		} else {
			page, err = s.questionFields(ctx, c, key.Search)
		}
	}
	if errors.Is(err, ErrMissing) {
		return jsonprofile.Field{}, errQuestionSchemaChanged
	}
	if err != nil {
		return jsonprofile.Field{}, err
	}
	if !page.CoverageComplete || page.Source != header.Source || page.Generation != header.Generation {
		return jsonprofile.Field{}, ErrConflict
	}
	for _, f := range page.Fields {
		if f.ID == id {
			return f, nil
		}
	}
	if page.NextPath != "" {
		return jsonprofile.Field{}, ErrUnsupported
	}
	return jsonprofile.Field{}, errQuestionSchemaChanged
}

func compatibleQuestionField(old QuestionField, current jsonprofile.Field) bool {
	if old.ID != current.ID || old.Path != current.Path || len(old.Arrays) != len(current.ArrayAncestors) || old.ExactInt64 != current.ExactInt64() {
		return false
	}
	for i := range old.Arrays {
		if old.Arrays[i] != current.ArrayAncestors[i] {
			return false
		}
	}
	// Null/missing frequency and value/cardinality/format statistics are data,
	// not executable type changes. Present non-null types must remain identical.
	for typ, n := range old.Types {
		if typ != "null" && n > 0 && current.Types[typ] <= 0 {
			return false
		}
	}
	for typ, n := range current.Types {
		if typ != "null" && n > 0 && old.Types[typ] <= 0 {
			return false
		}
	}
	return true
}
