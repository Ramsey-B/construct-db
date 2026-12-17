package collectionapi

import "jsonstorage/internal/queryspec"

func bindQuestionTree(p *queryspec.Plan, in QuestionRequest, schemas map[string]Schema, scopes map[string]QuestionScope, fields map[string]map[string]bool, relations map[string]QuestionRelation, meta QuestionContext) (Query, bool) {
	bad := func() (Query, bool) { return Query{}, false }
	if p.ValidateShape() != nil || (p.Mode != "records" && p.Mode != "count" && p.Mode != "sum") {
		return bad()
	}
	q := Query{Limits: in.Limits}
	adj := map[string][]string{p.Collection: {}}
	for _, id := range p.Relations {
		r, ok := relations[id]
		if !ok {
			return bad()
		}
		l, rcol := r.Definition.Left.Collection, r.Definition.Right.Collection
		adj[l] = append(adj[l], rcol)
		adj[rcol] = append(adj[rcol], l)
		q.Relationships = append(q.Relationships, RelationshipVersion{ID: id, Revision: r.Revision})
	}
	if len(adj) != len(p.Relations)+1 {
		return bad()
	}
	visited := map[string]bool{}
	queue := []string{p.Collection}
	for len(queue) > 0 {
		col := queue[0]
		queue = queue[1:]
		if visited[col] {
			continue
		}
		visited[col] = true
		queue = append(queue, adj[col]...)
	}
	if len(visited) != len(adj) {
		return bad()
	}
	for _, scope := range in.Scope {
		if !visited[scope.Collection] {
			continue
		}
		g, ok := schemas[scope.Collection]
		if !ok || g.Generation < 1 {
			return bad()
		}
		q.Collections = append(q.Collections, CollectionVersion{Collection: scope.Collection, Generation: g.Generation, After: scopes[scope.Collection].After})
	}
	if len(q.Collections) != len(adj) {
		return bad()
	}
	for _, id := range append(append([]string{}, p.GroupBy...), p.SumField) {
		if id != "" && !fields[p.Output][id] {
			return bad()
		}
	}
	lookup := questionFieldLookup(meta)
	if p.ArrayMatches > 0 {
		var path string
		for _, pred := range p.Predicates {
			if pred.Side != p.Output {
				continue
			}
			a := lookup[p.Output][pred.Field].Arrays
			if len(a) == 0 {
				continue
			}
			if len(a) != 1 || path != "" && path != a[0] {
				return bad()
			}
			path = a[0]
		}
		if path == "" {
			return bad()
		}
	}
	normalize := func(predicates []queryspec.Predicate) bool {
		for i, pred := range predicates {
			if !visited[pred.Side] || !fields[pred.Side][pred.Field] {
				return false
			}
			if queryspec.NullaryPredicate(pred.Op) {
				if len(pred.Value) != 0 && string(pred.Value) != "null" {
					return false
				}
				predicates[i].Value = nil
				continue
			}
			if implicitFieldReferencePredicate(pred, in.Question, lookup) {
				return false
			}
			rewriteBareBooleanStringPredicate(&predicates[i], lookup[pred.Side][pred.Field])
		}
		return true
	}
	if !normalize(p.Predicates) {
		return bad()
	}
	for _, b := range p.AnyOf {
		if !normalize(b.Predicates) {
			return bad()
		}
	}
	q.Plan = *p
	return q, true
}
