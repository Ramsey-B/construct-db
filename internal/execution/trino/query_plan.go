package trino

import (
	"fmt"
	"sort"
	"strings"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// QuerySource is a trusted, already captured raw-record table. Snapshot zero
// means an empty table, never latest. Production admission/UUID and remote
// lifetime protection belong to the host adapter (T2.C), not model proposals.
type QuerySource struct {
	Table      TableName
	SnapshotID int64
	TableUUID  string
	Prepared   *PreparedQuerySource
	Selection  *queryspec.RecordSelection `json:"-"`
}

type QueryInput struct {
	Catalog queryspec.Catalog
	Sources map[string]QuerySource
}

// QueryProgram is not an authorized execution handle. Before SQL may run, every
// Integrity check must return zero, then Coverage, Contracts and Transforms,
// against the SAME protected source vector. Integrity takes priority over schema
// drift. Summary is executed next; PayloadSQL checks its exact status/budgets
// before allowing bounded record retrieval from the same immutable source vector.
// Grouped output includes its bounded payload in Summary, in one execution.
type QueryProgram struct {
	order               *queryspec.RecordOrder
	orderField          queryspec.Field
	PreparedCollections []string // Actual selected sources, not merely offered descriptors.
	Integrity           []string
	Coverage            []string // valid source, but referenced-path evidence unavailable
	Contracts           []string
	Transforms          []string // invalid declared key inputs, not retryable schema drift
	Summary             string
	payload             string
	mode                string
	grouped             bool
	groupTypes          []string
	limits              queryspec.Limits
	page                *queryspec.RecordPageRequest
}

type queryNode struct {
	name, alias string
	fields      map[string]queryspec.Field
	required    []string
	edges       []int
	transforms  []*schemacatalog.KeyTransform
}

// CompileQuery consumes only the logical plan and server catalog. It does not
// accept caller SQL. Summary returns count/sum/invalid/bytes/group-count.
// Admitted payload rows contain id and payload, plus the source content hash for
// records. Raw bytes use base64 without normalization. DecodeOutput verifies
// payload completeness; the host supplies source authority and remote lifetime.
func CompileQuery(in QueryInput, proposal queryspec.Plan, limits queryspec.Limits) (QueryProgram, error) {
	return compileQuery(in, proposal, limits, nil)
}

func compileQuery(in QueryInput, proposal queryspec.Plan, limits queryspec.Limits, page *queryspec.RecordPageRequest) (QueryProgram, error) {
	if page == nil && proposal.OrderBy != nil {
		return QueryProgram{}, queryspec.ErrPlan
	}
	p, err := queryTreePlan(in.Catalog, proposal)
	if err != nil {
		return QueryProgram{}, err
	}
	if p.ValidateArrayMatches(in.Catalog) != nil || in.Catalog.Tenant == "" || limits.Rows < 1 || limits.Rows > 1000 || limits.Bytes < 1 || limits.Bytes > 8<<20 || !p.WithinGraphBudget() || (p.Mode != "count" && p.Mode != "sum" && p.Mode != "records") || (p.Mode == "records" && len(p.GroupBy) > 0) || (p.Mode != "sum" && p.SumField != "") {
		return QueryProgram{}, queryspec.ErrPlan
	}
	var nodes []*queryNode
	byName := map[string]*queryNode{}
	add := func(name string) *queryNode {
		if n := byName[name]; n != nil {
			return n
		}
		n := &queryNode{name: name, alias: fmt.Sprintf("n%d", len(nodes)), fields: in.Catalog.Collections[name].Fields}
		nodes = append(nodes, n)
		byName[name] = n
		return n
	}
	add(p.Collection)
	edges := make([]queryspec.Relation, len(p.Relations))
	for i, id := range p.Relations {
		r, ok := in.Catalog.Relations[id]
		if !ok || r.Left == "" || r.Right == "" || r.Left == r.Right || len(r.Pairs) < 1 || len(r.Pairs) > 4 || (r.KeyMode != "" && r.KeyMode != schemacatalog.ElementTupleV1) {
			return QueryProgram{}, queryspec.ErrPlan
		}
		edges[i] = r
		for _, name := range []string{r.Left, r.Right} {
			n := add(name)
			n.edges = append(n.edges, i)
		}
	}
	if len(nodes) != len(edges)+1 {
		return QueryProgram{}, queryspec.ErrPlan
	}
	visited := map[string]bool{}
	children := map[string][]int{}
	var post []*queryNode
	var walk func(string, int) bool
	walk = func(name string, parent int) bool {
		if visited[name] {
			return false
		}
		visited[name] = true
		for _, i := range byName[name].edges {
			if i == parent {
				continue
			}
			r := edges[i]
			other := r.Left
			if other == name {
				other = r.Right
			}
			if !walk(other, i) {
				return false
			}
			children[name] = append(children[name], i)
		}
		post = append(post, byName[name])
		return true
	}
	if !walk(p.Collection, -1) || len(visited) != len(nodes) {
		return QueryProgram{}, queryspec.ErrPlan
	}
	allPreds := append([]queryspec.Predicate(nil), p.Predicates...)
	for _, branch := range p.AnyOf {
		allPreds = append(allPreds, branch.Predicates...)
	}
	for _, pred := range allPreds {
		if byName[pred.Side] == nil {
			return QueryProgram{}, queryspec.ErrPlan
		}
	}
	var q queryExpressions
	program := QueryProgram{mode: p.Mode, grouped: len(p.GroupBy) > 0, limits: limits, page: page, order: p.OrderBy}
	if p.OrderBy != nil && p.OrderBy.Field != "" {
		program.orderField = in.Catalog.Collections[p.Collection].Fields[p.OrderBy.Field]
	}
	for _, id := range p.GroupBy {
		program.groupTypes = append(program.groupTypes, in.Catalog.Collections[p.Collection].Fields[id].Type)
	}
	for _, n := range nodes {
		col, ok := in.Catalog.Collections[n.name]
		s, found := in.Sources[n.name]
		if !ok || !found || n.name == "" || s.SnapshotID < 0 {
			return QueryProgram{}, queryspec.ErrPlan
		}
		required := map[string]bool{}
		for _, i := range n.edges {
			r := edges[i]
			for _, pair := range r.Pairs {
				id, tr := pair.Left, pair.LeftTransform
				if n.name == r.Right {
					id, tr = pair.Right, pair.RightTransform
				}
				if tr != nil && (id != "" || tr.Validate() != nil || r.KeyMode == schemacatalog.ElementTupleV1) {
					return QueryProgram{}, queryspec.ErrPlan
				}
				if tr != nil {
					n.transforms = append(n.transforms, tr)
				}
				for _, id := range schemacatalog.KeyFields(id, tr) {
					f, ok := col.Fields[id]
					if !ok || ((tr != nil || r.KeyMode == "") && (f.Array != nil || len(f.Nested) > 0)) || (tr != nil && f.Type != "string") {
						return QueryProgram{}, queryspec.ErrPlan
					}
					required[id] = true
				}
			}
		}
		for _, pred := range allPreds {
			if pred.Side == n.name {
				required[pred.Field] = true
			}
		}
		if n.name == p.Collection {
			if p.OrderBy != nil && p.OrderBy.Field != "" {
				f, ok := col.Fields[p.OrderBy.Field]
				if !ok || !queryspec.OrderableField(f) {
					return QueryProgram{}, queryspec.ErrPlan
				}
				required[p.OrderBy.Field] = true
			}
			if p.Mode == "sum" {
				f, ok := col.Fields[p.SumField]
				if !ok || f.Type != "integer" || f.Array != nil || len(f.Nested) > 0 {
					return QueryProgram{}, queryspec.ErrPlan
				}
				required[p.SumField] = true
			}
			seen := map[string]bool{}
			for _, id := range p.GroupBy {
				f, ok := col.Fields[id]
				if !ok || seen[id] || f.Array != nil || len(f.Nested) > 0 {
					return QueryProgram{}, queryspec.ErrPlan
				}
				seen[id] = true
				required[id] = true
			}
		}
		for id := range required {
			f, ok := col.Fields[id]
			if !ok || queryspec.ValidatePath(f.Path) != nil || (f.Type != "string" && f.Type != "integer" && f.Type != "boolean") || (f.Format != "" && (f.Type != "string" || (f.Format != "iso-date" && f.Format != "rfc3339-date-time"))) {
				return QueryProgram{}, queryspec.ErrPlan
			}
			if _, e := f.ArrayChain(); e != nil {
				return QueryProgram{}, e
			}
			n.required = append(n.required, id)
		}
		sort.Strings(n.required)
		source, e := querySourceSQL(s)
		if e != nil {
			return QueryProgram{}, e
		}
		cuts := make(map[string]queryspec.SelectionCut, len(in.Sources))
		for name, source := range in.Sources {
			cuts[name] = queryspec.SelectionCut{UUID: source.TableUUID, Snapshot: source.SnapshotID}
		}
		ids, _ := s.Selection.RecordsForQuery(in.Catalog.Tenant, n.name, p, in.Catalog, cuts)
		prepared, e := q.prepareQueryNode(in.Catalog.Tenant, n, col, s, ids)
		if e != nil {
			return QueryProgram{}, e
		}
		if prepared != nil {
			if n.alias == "n0" && p.Mode == "records" {
				q.hydration = &recordHydration{source: source, tenant: in.Catalog.Tenant, collection: n.name}
			}
			program.PreparedCollections = append(program.PreparedCollections, n.name)
			if prepared.integrity != "" {
				program.Integrity = append(program.Integrity, prepared.integrity)
			}
			if prepared.coverage != "" {
				program.Coverage = append(program.Coverage, prepared.coverage)
			}
			if prepared.contract != "" {
				program.Contracts = append(program.Contracts, prepared.contract)
			}
			if prepared.transform != "" {
				program.Transforms = append(program.Transforms, prepared.transform)
			}
			continue
		}
		integrity, contract, transform, e := querySourceGuards(in.Catalog.Tenant, n, col, source)
		if e != nil {
			return QueryProgram{}, e
		}
		program.Integrity = append(program.Integrity, integrity)
		coverage, e := queryCoverageGuard(n, col, source)
		if e != nil {
			return QueryProgram{}, e
		}
		if coverage != "" {
			program.Coverage = append(program.Coverage, coverage)
		}
		if contract != "" {
			program.Contracts = append(program.Contracts, contract)
		}
		if transform != "" {
			program.Transforms = append(program.Transforms, transform)
		}
		q.ctes = append(q.ctes, n.alias+"_base AS (SELECT record_id id,raw_bytes,content_hash,"+q.jsonDocument("from_utf8(raw_bytes)")+" j FROM "+source+" WHERE NOT deleted)")
	}
	branches := p.AnyOf
	if len(branches) == 0 {
		branches = []queryspec.FilterBranch{{}}
	}
	var roots []string
	// Carry only scalar aggregate inputs through witnesses. Re-reading n0_base
	// after matching duplicates the root scan; carrying the whole JSON/ROW would
	// instead inflate DISTINCT and exchange state. Records retain raw hydration.
	carryAggregate := p.Mode != "records" || (p.OrderBy != nil && p.OrderBy.Field != "")
	var outputFields, outputColumns []string
	outputValues := map[string]preparedValue{}
	if carryAggregate {
		if p.OrderBy != nil && p.OrderBy.Field != "" {
			outputFields = append(outputFields, p.OrderBy.Field)
		}
		outputFields = append(outputFields, p.GroupBy...)
		if p.Mode == "sum" {
			outputFields = append(outputFields, p.SumField)
		}
		seen := map[string]bool{}
		unique := outputFields[:0]
		for _, id := range outputFields {
			if !seen[id] {
				seen[id] = true
				unique = append(unique, id)
			}
		}
		outputFields = unique
		for i, id := range outputFields {
			v, k := fmt.Sprintf("output_%d_v", i), fmt.Sprintf("output_%d_k", i)
			outputColumns = append(outputColumns, v, k)
			outputValues[preparedFieldKey(nodes[0].fields[id])] = preparedValue{v, k}
		}
	}
	keyTypes := map[int][]string{}
	for bi, branch := range branches {
		prefix := fmt.Sprintf("b%d_", bi)
		predicates := append(append([]queryspec.Predicate(nil), p.Predicates...), branch.Predicates...)
		for _, n := range nodes {
			var preds []queryspec.Predicate
			for _, pred := range predicates {
				if pred.Side == n.name {
					preds = append(preds, pred)
				}
			}
			var arrayKeys []string
			for _, i := range n.edges {
				r := edges[i]
				if r.KeyMode == schemacatalog.ElementTupleV1 {
					for _, pair := range r.Pairs {
						id := pair.Left
						if r.Right == n.name {
							id = pair.Right
						}
						arrayKeys = append(arrayKeys, id)
					}
				}
			}
			from, conditions, arrayValues, e := q.witness(n.alias+"_base", n.fields, preds, arrayKeys)
			if e != nil {
				return QueryProgram{}, e
			}
			columns := []string{"b.id"}
			if carryAggregate && n.alias == "n0" {
				for i, id := range outputFields {
					value, kind, e := q.value("b.j", n.fields[id])
					if e != nil {
						return QueryProgram{}, e
					}
					columns = append(columns, value+" "+outputColumns[2*i], kind+" "+outputColumns[2*i+1])
				}
			}
			ki := 0
			for _, i := range n.edges {
				r := edges[i]
				var types []string
				for pi, pair := range r.Pairs {
					id, tr := pair.Left, pair.LeftTransform
					if r.Right == n.name {
						id, tr = pair.Right, pair.RightTransform
					}
					var v, typ string
					if r.KeyMode == schemacatalog.ElementTupleV1 {
						v, typ = arrayValues[ki], n.fields[id].Type
						ki++
					} else {
						v, typ, _, e = q.keyValue("b.j", id, tr, n.fields)
						if e != nil {
							return QueryProgram{}, e
						}
					}
					types = append(types, typ)
					columns = append(columns, fmt.Sprintf("%s k%d_%d", v, i, pi))
				}
				if old, ok := keyTypes[i]; ok && strings.Join(old, ",") != strings.Join(types, ",") {
					return QueryProgram{}, queryspec.ErrPlan
				}
				keyTypes[i] = types
			}
			// Descendants are tested by EXISTS, so duplicate witnesses cannot
			// multiply a parent's matches. Root outputs deduplicate parents after
			// all relationships/branches match. DISTINCT here instead hashes and
			// exchanges the pre-filter population (including unused child IDs).
			q.ctes = append(q.ctes, prefix+n.alias+"_keyed AS (SELECT "+strings.Join(columns, ",")+" FROM "+from+" WHERE "+strings.Join(conditions, " AND ")+")")
		}
		for _, n := range post {
			conditions := []string{"TRUE"}
			for _, i := range children[n.name] {
				r := edges[i]
				other := r.Left
				if other == n.name {
					other = r.Right
				}
				var on []string
				for pi := range r.Pairs {
					on = append(on, fmt.Sprintf("a.k%d_%d=z.k%d_%d", i, pi, i, pi))
				}
				conditions = append(conditions, "EXISTS (SELECT 1 FROM "+prefix+byName[other].alias+"_live z WHERE "+strings.Join(on, " AND ")+")")
			}
			q.ctes = append(q.ctes, prefix+n.alias+"_live AS (SELECT a.* FROM "+prefix+n.alias+"_keyed a WHERE "+strings.Join(conditions, " AND ")+")")
		}
		rootColumns := append([]string{"id"}, outputColumns...)
		root := "SELECT " + strings.Join(rootColumns, ",") + " FROM " + prefix + "n0_live"
		if p.ArrayMatches > 0 {
			root += fmt.Sprintf(" GROUP BY %s HAVING count(*)=%d", strings.Join(rootColumns, ","), p.ArrayMatches)
		}
		roots = append(roots, root)
	}
	q.ctes = append(q.ctes, "matching_ids AS ("+strings.Join(roots, " UNION ")+")")
	if q.hydration != nil {
		// Preserve full-selection integrity, including off-page matches. Only
		// digests/status leave this statement; output hydration is bounded below.
		integrity, e := q.statement("SELECT count_if(hydration_invalid IS DISTINCT FROM FALSE) FROM (" + q.hydrateRecords("(SELECT DISTINCT id FROM matching_ids)") + ") selected_records")
		if e != nil {
			return QueryProgram{}, e
		}
		program.Integrity = append(program.Integrity, integrity)
	}
	if q.hydration != nil && page == nil {
		// An extra key proves a row-budget refusal without hydrating the entire
		// matching population. No truncated result is labelled complete.
		q.ctes = append(q.ctes, fmt.Sprintf("record_keys AS (SELECT DISTINCT id FROM matching_ids ORDER BY id LIMIT %d)", limits.Rows+1))
		q.ctes = append(q.ctes, "matched AS ("+q.hydrateRecords("record_keys")+")")
	} else if carryAggregate {
		// Collapse duplicate array witnesses and overlapping OR branches once
		// per parent, not once per join key. Scalar inputs are parent-invariant.
		q.ctes = append(q.ctes, "matched AS (SELECT DISTINCT * FROM matching_ids)")
	} else if page == nil {
		q.ctes = append(q.ctes, "matched AS (SELECT b.* FROM n0_base b JOIN (SELECT DISTINCT id FROM matching_ids) m ON b.id=m.id)")
	}
	q.bindPreparedRoot("n0_base", "j", "")
	if carryAggregate {
		q.projected = map[string]map[string]preparedValue{"j": outputValues}
	}
	if page != nil {
		program.Summary, program.payload, err = q.recordPageOutput(*page, p.OrderBy, program.orderField)
	} else {
		program.Summary, program.payload, err = q.queryOutput(p, nodes[0].fields, limits)
	}
	return program, err
}

func queryTreePlan(c queryspec.Catalog, p queryspec.Plan) (queryspec.Plan, error) {
	if p.ValidateShape() != nil {
		return p, queryspec.ErrPlan
	}
	if p.Version == queryspec.JoinTreeV1 {
		return p, nil
	}
	if p.Output != "left" && p.Output != "right" {
		return p, queryspec.ErrPlan
	}
	sides := map[string]string{"left": p.Collection}
	if p.Relation != "" {
		r, ok := c.Relations[p.Relation]
		if !ok || p.Collection != "" {
			return p, queryspec.ErrPlan
		}
		sides["left"], sides["right"] = r.Left, r.Right
		p.Relations = []string{p.Relation}
	} else if p.Output != "left" {
		return p, queryspec.ErrPlan
	}
	p.Collection = sides[p.Output]
	p.Output = p.Collection
	p.Relation = ""
	p.Version = queryspec.JoinTreeV1
	p.Predicates = append([]queryspec.Predicate(nil), p.Predicates...)
	for i := range p.Predicates {
		side := sides[p.Predicates[i].Side]
		if side == "" {
			return p, queryspec.ErrPlan
		}
		p.Predicates[i].Side = side
	}
	return p, p.ValidateShape()
}

func querySourceSQL(s QuerySource) (string, error) {
	name, err := s.Table.sql()
	if err != nil || s.SnapshotID < 0 {
		return "", queryspec.ErrPlan
	}
	if s.SnapshotID == 0 {
		return "(SELECT CAST(NULL AS VARCHAR) tenant_id,CAST(NULL AS VARCHAR) collection_id,CAST(NULL AS VARCHAR) record_id,CAST(NULL AS BIGINT) revision,CAST(NULL AS VARCHAR) operation_id,CAST(NULL AS BOOLEAN) deleted,CAST(NULL AS VARBINARY) raw_bytes,CAST(NULL AS VARCHAR) content_hash,CAST(NULL AS VARBINARY) profile_json,CAST(NULL AS BOOLEAN) projection_complete WHERE FALSE)", nil
	}
	return fmt.Sprintf("%s FOR VERSION AS OF %d", name, s.SnapshotID), nil
}
