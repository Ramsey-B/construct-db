package lakerecords

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

type treeEdge struct {
	relation QueryRelation
	index    int
}
type treeNode struct {
	collection, sql string
	edges           []treeEdge
}

// Each node is a parent/element witness, not a bag of independently matching
// edges. Bottom-up semijoins retain that witness across every incident edge and
// avoids materializing a many-to-many Cartesian product. Only connected trees
// are supported; aliases/cycles require a separate explicit logical contract.
func compileJoinTree(c QueryCut, catalog QueryCatalog, p QueryPlan, limits QueryLimits) (querySQL, error) {
	q := querySQL{projectionStages: c.projectionStages}
	bad := func() (querySQL, error) { return querySQL{}, ErrQueryPlan }
	if p.ValidateShape() != nil || p.ValidateArrayMatches(catalog) != nil || catalog.Tenant != c.tenant || limits.Rows < 1 || limits.Rows > 1000 || limits.Bytes < 1 || limits.Bytes > 8<<20 || (p.Mode != "records" && p.Mode != "count" && p.Mode != "sum") || (len(p.GroupBy) > 0 && p.Mode == "records") {
		return bad()
	}
	if !p.WithinGraphBudget() {
		return querySQL{}, ErrQueryBudget
	}
	if (p.Mode == "sum") != (p.SumField != "") {
		return bad()
	}
	nodes := []*treeNode{}
	byName := map[string]*treeNode{}
	add := func(name string) *treeNode {
		if n := byName[name]; n != nil {
			return n
		}
		n := &treeNode{collection: name, sql: fmt.Sprintf("n%d", len(nodes))}
		nodes = append(nodes, n)
		byName[name] = n
		return n
	}
	add(p.Collection)
	for i, id := range p.Relations {
		r, ok := catalog.Relations[id]
		if !ok || r.Left == "" || r.Right == "" || r.Left == r.Right || len(r.Pairs) < 1 || len(r.Pairs) > 4 || (r.KeyMode != "" && r.KeyMode != schemacatalog.ElementTupleV1) {
			return bad()
		}
		e := treeEdge{r, i}
		left, right := add(r.Left), add(r.Right)
		left.edges = append(left.edges, e)
		right.edges = append(right.edges, e)
	}
	if len(nodes) != len(p.Relations)+1 || len(nodes) > queryspec.MaxTreeCollections {
		return bad()
	}
	// Raw nodes in a relationship graph share one exact, pruned stage. This
	// validates each immutable source once and lets DuckDB schedule the bucket
	// branches together instead of serially reopening them for each node.
	q.coalesceRawStages = len(p.Relations) > 0
	// Establish postorder and reject disconnected components/parallel edges.
	visited := map[string]bool{}
	post := []*treeNode{}
	children := map[string][]treeEdge{}
	var walk func(string, int) bool
	walk = func(name string, parent int) bool {
		if visited[name] {
			return false
		}
		visited[name] = true
		for _, e := range byName[name].edges {
			if e.index == parent {
				continue
			}
			other := e.relation.Left
			if other == name {
				other = e.relation.Right
			}
			if !walk(other, e.index) {
				return false
			}
			children[name] = append(children[name], e)
		}
		post = append(post, byName[name])
		return true
	}
	if !walk(p.Collection, -1) || len(visited) != len(nodes) {
		return bad()
	}
	allPreds := append([]QueryPredicate{}, p.Predicates...)
	for _, b := range p.AnyOf {
		allPreds = append(allPreds, b.Predicates...)
	}
	for _, pred := range allPreds {
		if byName[pred.Side] == nil {
			return bad()
		}
	}
	var ctes, coverage, transformChecks []string
	typed := map[string]bool{}
	used := map[string][]QueryField{}
	sources := map[string]string{}
	keyTypes := map[int][]string{}
	// An unrestricted aggregate can stream its root rows once the
	// immutable-source guard has proved unique record IDs. There are no
	// predicates, array witnesses or joins that can change that population.
	directAggregate := p.Mode != "records" && len(nodes) == 1 &&
		len(p.Predicates) == 0 && len(p.AnyOf) == 0 && len(p.GroupBy) == 0
	// Prepare each protected source once, including whole-source guards even
	// when a predicate or another collection would make the answer empty.
	for _, n := range nodes {
		col, ok := catalog.Collections[n.collection]
		s, found := c.tables[n.collection]
		if !ok || !found || n.collection == "" {
			return bad()
		}
		required := []QueryField{}
		require := func(id string) bool {
			f, ok := col.Fields[id]
			if !ok {
				return false
			}
			for _, old := range required {
				if reflect.DeepEqual(old, f) {
					return true
				}
			}
			required = append(required, f)
			return true
		}
		for _, e := range n.edges {
			for _, pair := range e.relation.Pairs {
				id, tr := pair.Left, pair.LeftTransform
				if e.relation.Right == n.collection {
					id, tr = pair.Right, pair.RightTransform
				}
				if e.relation.KeyMode == schemacatalog.ElementTupleV1 && (pair.LeftTransform != nil || pair.RightTransform != nil) {
					return bad()
				}
				for _, id := range schemacatalog.KeyFields(id, tr) {
					if !require(id) {
						return bad()
					}
				}
			}
		}
		for _, pred := range allPreds {
			if pred.Side == n.collection && !require(pred.Field) {
				return bad()
			}
		}
		if n.collection == p.Output {
			if p.OrderBy != nil && p.OrderBy.Field != "" {
				f, ok := col.Fields[p.OrderBy.Field]
				if !ok || !queryspec.OrderableField(f) || !require(p.OrderBy.Field) {
					return bad()
				}
			}
			if p.Mode == "sum" && !require(p.SumField) {
				return bad()
			}
			seen := map[string]bool{}
			for _, id := range p.GroupBy {
				f, ok := col.Fields[id]
				if !ok || seen[id] || f.Array != nil || len(f.Nested) != 0 || !require(id) {
					return bad()
				}
				seen[id] = true
			}
		}
		if directAggregate && p.Mode == "sum" && p.Output == n.collection && len(required) == 1 {
			if exact, ok := s.exactIntegerSum(c.tenant, n.collection, required[0]); ok {
				return exact, nil
			}
		}
		source := emptyQueryTable
		if s.SnapshotID != 0 {
			source = "iceberg_scan(" + q.param(s.MetadataLocation) + ",snapshot_from_id:=" + q.param(s.SnapshotID) + ")"
		}
		tenant, collection := q.param(c.tenant), q.param(n.collection)
		sources[n.sql], used[n.sql] = source, required
		delete(q.projected, "b.j")
		published := s.publishedFor(c.tenant, n.collection)
		// Direct bulk registration contains raw rows. A current cut without
		// complete artifact coverage should stream that exact source rather
		// than scan all inline columns to discover that it needs fallback.
		if directAggregate && p.Mode == "sum" && !published && s.rawIdentityVerified && s.rawBulkImport &&
			s.selection == nil && s.selectionIDs == nil &&
			!col.ValidateTypes && len(required) == 1 && required[0].Type == "integer" && required[0].Array == nil &&
			len(required[0].Nested) == 0 && required[0].Format == "" {
			return q.rawCollectionAggregate(source, tenant, collection, required)
		}
		projectedSource, expectedRows := q.projectionSource(source, s, c.projectedReady[n.sql])
		if directAggregate && p.Mode == "sum" && expectedRows < 0 && c.projectedReady[n.sql] && s.rawIdentityVerified &&
			len(required) == 1 && required[0].Type == "integer" && required[0].Format == "" {
			for _, projected := range s.projections {
				if projected.Matches(required[0]) {
					return q.inlineCollectionSum(n.sql, source, tenant, collection, s, projected, col.ValidateTypes), nil
				}
			}
		}
		pc, pg, projected, err := q.projectedSide(n.sql, projectedSource, tenant, collection, required, s, c.projectedReady[n.sql], col.ValidateTypes, expectedRows, published)
		if err != nil {
			return bad()
		}
		typed[n.sql] = projected
		if projected {
			// A guard-free side is backed by both immutable publication and exact
			// selected-field evidence. In that case hashing and joining the same
			// set of unique parent IDs adds work without changing the population.
			directAggregate = directAggregate && published && expectedRows >= 0 && len(pg) == 0 && len(s.selectionIDs) == 0
			ctes = append(ctes, pc...)
			coverage = append(coverage, pg...)
		} else {
			guard, compact, err := q.subtreeSourceChecks(n.sql, source, tenant, collection, required, s, c.projectedReady[n.sql], col.ValidateTypes)
			if err == nil && !compact && directAggregate && !col.ValidateTypes && s.rawIdentityVerified {
				return q.rawCollectionAggregate(source, tenant, collection, required)
			}
			if err == nil && !compact {
				guard, err = q.rawSourceChecks(n.sql, source, tenant, collection, required, col.ValidateTypes)
			}
			if err != nil {
				return bad()
			}
			if compact {
				directAggregate = false
			}
			coverage = append(coverage, guard)
			narrow, err := q.rawValueSide(n.sql, source, tenant, collection, required, n.collection == p.Output && !directAggregate)
			if err != nil {
				return bad()
			}
			ctes = append(ctes, narrow)
		}
	}
	branches := p.AnyOf
	if len(branches) == 0 && !directAggregate {
		branches = append(branches, queryspec.FilterBranch{})
	}
	// A protected typed root already has parent-invariant scalar values.
	// Carry just those inputs through the semijoins. Rejoining n0_base would
	// reopen the same Parquet files or pin the full array-bearing population.
	carry := typed["n0"] && !directAggregate && p.Mode != "records"
	rootCols := []string{"id"}
	if carry {
		fields := catalog.Collections[p.Output].Fields
		for i, f := range used["n0"] {
			if (p.Mode == "sum" && reflect.DeepEqual(fields[p.SumField], f)) || slices.ContainsFunc(p.GroupBy, func(id string) bool { return reflect.DeepEqual(fields[id], f) }) {
				rootCols = append(rootCols, fmt.Sprintf("qv_%d", i), fmt.Sprintf("qt_%d", i))
			}
		}
	}
	var rootIDs []string
	for bi, branch := range branches {
		prefix := fmt.Sprintf("b%d_", bi)
		preds := append(append([]QueryPredicate{}, p.Predicates...), branch.Predicates...)
		for _, n := range nodes {
			delete(q.projected, "b.j")
			delete(q.rawValues, "b.j")
			if typed[n.sql] {
				q.bindProjected("b.j", "b.", used[n.sql])
			} else if q.bindRawValues("b.j", "b.", used[n.sql]) != nil {
				return bad()
			}
			col := catalog.Collections[n.collection]
			var keyFields []QueryField
			for _, e := range n.edges {
				if e.relation.KeyMode == schemacatalog.ElementTupleV1 {
					for _, pair := range e.relation.Pairs {
						id := pair.Left
						if e.relation.Right == n.collection {
							id = pair.Right
						}
						keyFields = append(keyFields, col.Fields[id])
					}
				}
			}
			arrayFrom, conditions, err := q.arrayPredicates(n.sql+"_base", n.collection, col, preds, used[n.sql], keyFields...)
			if err != nil {
				return bad()
			}
			columns := []string{"b.id"}
			if n.sql == "n0" {
				for _, col := range rootCols[1:] {
					columns = append(columns, "b."+col)
				}
			}
			for _, e := range n.edges {
				types := []string{}
				for pi, pair := range e.relation.Pairs {
					id, tr := pair.Left, pair.LeftTransform
					if e.relation.Right == n.collection {
						id, tr = pair.Right, pair.RightTransform
					}
					var value, typ, invalid string
					if e.relation.KeyMode == schemacatalog.ElementTupleV1 {
						f := col.Fields[id]
						chain, err := arrayChain(f)
						if err != nil {
							return bad()
						}
						base := "b.j"
						if len(chain) > 0 {
							base = fmt.Sprintf("b.ae%d", len(chain)-1)
						}
						value, _, err = q.value(base, f)
						typ, invalid = f.Type, "FALSE"
						if err != nil {
							return bad()
						}
					} else {
						value, typ, invalid, err = q.keyValue("b.j", id, tr, col.Fields)
						if err != nil {
							return bad()
						}
					}
					types = append(types, typ)
					columns = append(columns, fmt.Sprintf("%s k%d_%d", value, e.index, pi))
					if tr != nil && bi == 0 && !q.preparedTransformCovered(n.sql, tr, col.Fields) {
						q.transforms = true
						transformChecks = append(transformChecks, "(SELECT count(*) FROM "+n.sql+"_base b WHERE "+invalid+")")
					}
				}
				if old, ok := keyTypes[e.index]; ok && !reflect.DeepEqual(old, types) {
					return bad()
				}
				keyTypes[e.index] = types
			}
			// Descendants are semijoins, so duplicate child keys cannot
			// multiply parents. Keep witnesses until all same-member predicates
			// have matched, then deduplicate only final parent identities below.
			// A DISTINCT here hashes every witness/unused child ID and can prevent
			// decorrelation of the semijoin into a narrow key-only hash table.
			ctes = append(ctes, prefix+n.sql+"_keyed AS NOT MATERIALIZED (SELECT "+strings.Join(columns, ",")+" FROM "+arrayFrom+" WHERE "+strings.Join(conditions, " AND ")+")")
		}
		for _, n := range post {
			from := prefix + n.sql + "_keyed a"
			for _, e := range children[n.collection] {
				other := e.relation.Left
				if other == n.collection {
					other = e.relation.Right
				}
				alias := fmt.Sprintf("z%d", e.index)
				on := []string{}
				for pi := range e.relation.Pairs {
					on = append(on, fmt.Sprintf("a.k%d_%d=%s.k%d_%d", e.index, pi, alias, e.index, pi))
				}
				// Keep all incident edges on this SAME witness row. An explicit
				// semijoin cannot multiply it and avoids correlated delimiter state
				// for every distinct outer key. SQL equality still excludes NULLs.
				from += " SEMI JOIN " + prefix + byName[other].sql + "_live " + alias + " ON " + strings.Join(on, " AND ")
			}
			ctes = append(ctes, prefix+n.sql+"_live AS (SELECT a.* FROM "+from+")")
		}
		root := "SELECT " + strings.Join(rootCols, ",") + " FROM " + prefix + "n0_live"
		if p.ArrayMatches > 0 {
			root += fmt.Sprintf(" GROUP BY ALL HAVING count(*)=%d", p.ArrayMatches)
		}
		rootIDs = append(rootIDs, root)
	}
	matchedColumns := "b.*"
	if !typed["n0"] {
		var err error
		matchedColumns, err = rawMatchedColumns("b.", used["n0"])
		if err != nil {
			return bad()
		}
	}
	matched := "SELECT " + matchedColumns + " FROM n0_base b"
	if !directAggregate {
		ctes = append(ctes, "matching_ids AS ("+strings.Join(rootIDs, " UNION ")+")")
		// Different branches or witnesses can match one output parent.
		if carry {
			matched = "SELECT DISTINCT * FROM matching_ids"
			if p.ArrayMatches > 0 {
				matched = "SELECT * FROM matching_ids"
			}
		} else {
			ctes = append(ctes, "unique_ids AS (SELECT DISTINCT id FROM matching_ids)")
			matched += " JOIN unique_ids m ON b.id=m.id"
		}
	}
	delete(q.projected, "j")
	if typed["n0"] {
		q.bindProjected("j", "", used["n0"])
	} else if q.bindRawValues("j", "", used["n0"]) != nil {
		return bad()
	}
	if p.Mode == "records" {
		identityColumns := "b.id,b.content_hash"
		if p.OrderBy != nil {
			q.recordOrder = p.OrderBy
			value := "b.id"
			if p.OrderBy.Field != "" {
				f := catalog.Collections[p.Output].Fields[p.OrderBy.Field]
				q.recordOrderField = f
				delete(q.projected, "b.j")
				delete(q.rawValues, "b.j")
				if typed["n0"] {
					q.bindProjected("b.j", "b.", used["n0"])
				} else if q.bindRawValues("b.j", "b.", used["n0"]) != nil {
					return bad()
				}
				var err error
				value, _, err = q.value("b.j", f)
				if err != nil {
					return bad()
				}
				if f.Type == "string" {
					value = "encode(" + value + ")"
				}
			} else {
				value = "encode(b.id)"
			}
			identityColumns += "," + value + " sort_key"
		}
		q.prepareRecordPages(ctes, "SELECT "+identityColumns+" FROM n0_base b JOIN unique_ids m ON b.id=m.id", sources["n0"], coverage)
		matchedColumns = strings.Replace(matchedColumns, "b.* EXCLUDE(qn", "b.* EXCLUDE(raw,qn", 1)
		if typed["n0"] {
			matchedColumns = "b.* EXCLUDE(raw)"
		}
		matched = "SELECT " + matchedColumns + ",r.raw_bytes raw FROM n0_base b JOIN unique_ids m ON b.id=m.id JOIN " + sources["n0"] + " r ON r.record_id=b.id"
		coverage = append(coverage, "SELECT count(*) blocked FROM matched WHERE raw IS NULL OR content_hash IS DISTINCT FROM sha256(raw)")
	}
	matchedMode := "MATERIALIZED"
	if p.Mode != "records" {
		// Aggregate-only plans consume matched once through stats. Avoid a
		// redundant materialized sink whose allocation grows with graph width.
		matchedMode = "NOT MATERIALIZED"
	}
	ctes = append(ctes, "matched AS "+matchedMode+" ("+matched+")", queryCoverageCTE(coverage))
	total, invalid, missing := "NULL::VARCHAR", "0::BIGINT", ""
	if len(transformChecks) > 0 {
		invalid = "(" + strings.Join(transformChecks, " + ") + ")"
	}
	if p.Mode == "sum" {
		f, ok := catalog.Collections[p.Output].Fields[p.SumField]
		if !ok || f.Type != "integer" || f.Array != nil || len(f.Nested) != 0 {
			return bad()
		}
		v, _, err := q.value("j", f)
		if err != nil {
			return bad()
		}
		total = "CAST(sum(CAST(" + v + " AS HUGEINT)) AS VARCHAR)"
		missing = "+count(*)-count(" + v + ")"
	}
	if len(p.GroupBy) > 0 {
		fields := []QueryField{}
		for _, id := range p.GroupBy {
			fields = append(fields, catalog.Collections[p.Output].Fields[id])
		}
		if q.groupQuery(ctes, fields, total, invalid, missing, limits) != nil {
			return bad()
		}
	} else {
		invalid += missing
		if p.Mode == "records" {
			q.recordInvalid = invalid
		}
		bytes := "0::HUGEINT"
		if p.Mode == "records" {
			bytes = "coalesce(sum(octet_length(raw)),0)"
		}
		ctes = append(ctes, "stats AS (SELECT count(*) n,"+bytes+" bytes,"+total+" total,"+invalid+" invalid FROM matched)")
		if p.Mode == "records" {
			gate := fmt.Sprintf("c.blocked=0 AND s.invalid=0 AND s.n<=%d AND s.bytes<=%d", limits.Rows, limits.Bytes)
			ctes = append(ctes, fmt.Sprintf("output_rows AS (SELECT m.id,m.raw FROM matched m CROSS JOIN coverage c CROSS JOIN stats s WHERE %s LIMIT %d)", gate, limits.Rows+1))
			q.text = "WITH " + strings.Join(ctes, ",\n") + " SELECT c.blocked,s.n,s.bytes,s.total,s.invalid,o.id,o.raw,0::BIGINT FROM coverage c CROSS JOIN stats s LEFT JOIN output_rows o ON TRUE ORDER BY o.id"
		} else {
			q.text = "WITH " + strings.Join(ctes, ",\n") + " SELECT c.blocked,s.n,s.bytes,s.total,s.invalid,NULL::VARCHAR,NULL::BLOB,0::BIGINT FROM coverage c CROSS JOIN stats s"
		}
	}
	nTyped := 0
	for _, yes := range typed {
		if yes {
			nTyped++
		}
	}
	q.strategy = "pinned_raw_json"
	if nTyped == len(nodes) {
		q.strategy = "pinned_typed_scalar"
	} else if nTyped > 0 {
		q.strategy = "pinned_mixed_scalar_raw"
	}
	if q.subtreeProjected {
		q.strategy = "pinned_compact_subtree"
	}
	if q.arrayArtifactProjected {
		q.strategy = "pinned_typed_array"
	}
	if q.artifactProjected {
		q.strategy += "_artifact"
	}
	return q, nil
}
