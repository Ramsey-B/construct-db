package lakerecords

import (
	"fmt"
	"jsonstorage/internal/schemacatalog"
)

func arrayChain(f QueryField) ([][]string, error) {
	return f.ArrayChain()
}

// One correlated ancestry chain per side, with predicates at any level. Sibling
// branches require explicit quantifier semantics and are rejected, not crossed.
func (q *querySQL) arrayPredicates(source, side string, col QueryCollection, predicates []QueryPredicate, required []QueryField, keys ...QueryField) (string, []string, error) {
	// Bindings belong to this side/branch, never a preceding typed array side.
	for depth := 0; depth < 4; depth++ {
		delete(q.projected, fmt.Sprintf("b.ae%d", depth))
	}
	var longest [][]string
	var chains [][][]string
	for _, f := range keys {
		chain, err := arrayChain(f)
		if err != nil {
			return "", nil, err
		}
		chains = append(chains, chain)
	}
	var witnesses []QueryField
	witnesses = append(witnesses, keys...)
	for _, p := range predicates {
		if p.Side != side {
			continue
		}
		f := col.Fields[p.Field]
		chain, err := arrayChain(f)
		if err != nil {
			return "", nil, err
		}
		chains = append(chains, chain)
		witnesses = append(witnesses, f)
	}
	var err error
	longest, err = schemacatalog.CorrelatedArrayChain(chains...)
	if err != nil {
		return "", nil, ErrQueryPlan
	}
	base, from := "b.j", source+" b"
	prepared, usePrepared := q.preparedArrays[source]
	if usePrepared {
		from, err = q.preparedArrayFrom(source, prepared, longest, required)
		if err != nil {
			return "", nil, err
		}
	}
	var previousAll, previousKeep []QueryField
	for i, path := range longest {
		if usePrepared {
			break
		}
		value, err := q.path(base, path)
		if err != nil {
			return "", nil, err
		}
		guard := "TRUE"
		elements := "TRY_CAST(" + value + " AS JSON[])"
		if node, ok := q.rawValues[base][rawPathKey(path)]; ok {
			value = node.value
			elements = "TRY_CAST(" + value + " AS JSON[])"
			if node.guard != "" {
				guard = node.guard
			}
		}
		alias := fmt.Sprintf("ae%d", i)
		// SELECT-list UNNEST streams each parent's elements. A correlated
		// json_each table function creates a delimiter join/hash keyed by the
		// entire array value, retaining unrelated wide member payloads. Keep
		// ancestors in the same row so nested predicates and tuple keys share
		// the exact witness. SQL NULL emitted for a JSON null array element is
		// restored to JSON null; absent/nonarray containers emit no rows.
		var compact string
		if i == 0 {
			var scalars []QueryField
			for _, f := range required {
				if f.Array == nil {
					scalars = append(scalars, f)
				}
			}
			compact, err = compactRawNodes("b.qn", required, scalars)
		} else {
			compact, err = compactRawNodes(fmt.Sprintf("b.an%d", i-1), previousAll, previousKeep)
		}
		if err != nil {
			return "", nil, err
		}
		consumed := "qn"
		if i > 0 {
			consumed = fmt.Sprintf("an%d", i-1)
		}
		// A failed JSON->JSON[] cast means a nonarray container, which has no
		// witnesses. Avoid CASE referencing the wide container twice; keep the
		// object-only traversal guard separate from the array value.
		from = "(SELECT b.* EXCLUDE(" + consumed + ")," + compact + " AS " + consumed + ",coalesce(unnest(" + elements + "),'null'::JSON) AS " + alias + " FROM " + from + " WHERE " + guard + ") b"
		var leaves []QueryField
		for _, f := range witnesses {
			chain, e := arrayChain(f)
			if e != nil {
				return "", nil, e
			}
			if len(chain) == i+1 {
				leaves = append(leaves, QueryField{Path: f.Path})
			}
		}
		all := append([]QueryField(nil), leaves...)
		if i+1 < len(longest) {
			all = append(all, QueryField{Path: longest[i+1]})
		}
		nodes, e := q.extractRawNodes("b."+alias, all)
		if e != nil {
			return "", nil, e
		}
		root := `regexp_extract(CAST(b.` + alias + ` AS VARCHAR),'^[ \t\r\n]*([^ \t\r\n])',1)`
		from = "(WITH narrowed AS MATERIALIZED (SELECT b.* EXCLUDE(" + alias + ")," + root + fmt.Sprintf(" AS ar%d,", i) + nodes + fmt.Sprintf(" AS an%d FROM ", i) + from + ") SELECT * FROM narrowed) b"
		base = "b." + alias
		if err = q.bindRawColumns(base, fmt.Sprintf("b.ar%d", i), fmt.Sprintf("b.an%d", i), all); err != nil {
			return "", nil, err
		}
		previousAll, previousKeep = all, leaves
	}
	conditions := []string{"TRUE"}
	for _, p := range predicates {
		if p.Side != side {
			continue
		}
		f := col.Fields[p.Field]
		chain, e := arrayChain(f)
		if e != nil {
			return "", nil, e
		}
		base := "b.j"
		if len(chain) > 0 {
			base = fmt.Sprintf("b.ae%d", len(chain)-1)
		}
		condition, e := q.predicate(base, f, p)
		if e != nil {
			return "", nil, e
		}
		conditions = append(conditions, condition)
	}
	return from, conditions, nil
}
