package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

// These logical contracts preserve the backend-independent query baseline.
// Catalog fields and approved relationships
// are trusted SERVER metadata. A model may propose only a QueryPlan, never paths,
// SQL, bucket locations, snapshots or relationship authority.
type QueryField = queryspec.Field
type QueryCollection = queryspec.Collection
type QueryPair = queryspec.Pair
type QueryRelation = queryspec.Relation
type QueryCatalog = queryspec.Catalog
type QueryPredicate = queryspec.Predicate
type QueryPlan = queryspec.Plan
type QueryLimits queryspec.Limits
type QueryRecord = queryspec.Record
type QueryResult struct {
	Complete  bool            `json:"complete"`
	Count     int64           `json:"count"`
	Sum       *string         `json:"sum,omitempty"` // Exact decimal integer, never float64.
	Records   []QueryRecord   `json:"records,omitempty"`
	Groups    []QueryGroup    `json:"groups,omitempty"`
	Snapshots []QuerySnapshot `json:"snapshots"`
	Strategy  string          `json:"strategy"`
}

var (
	ErrQueryPlan          = queryspec.ErrPlan
	ErrQueryCoverage      = errors.New("lake query coverage unavailable")
	ErrQuerySchemaChanged = errors.New("lake query field contract changed")
	ErrQueryBudget        = errors.New("lake query output exceeds budget")
)

// DecodeQueryPlan uses the shared duplicate-aware profiler before typed decoding;
// exact key spelling avoids encoding/json's case-insensitive field matching.
func DecodeQueryPlan(b []byte) (QueryPlan, error) {
	return queryspec.Decode(b)
}

type querySQL struct {
	preparedArrays         map[string]scalarProjection
	arrayArtifactProjected bool
	projectionStages       map[string]string
	coalesceRawStages      bool
	validateContracts      bool
	validateRawPayload     bool
	narrowWideRaw          bool
	serialRawAggregate     bool
	subtreeProjected       bool
	artifactProjected      bool
	checks                 []querySourceCheck
	stagedSources          map[string]string
	stagedTables           []string
	stagedVariables        []string
	rawStageInputs         []string
	rawStageTable          string
	rawStageCheck          int
	rawStageCheckSet       bool
	sourceCheckArg         int
	rawValues              map[string]map[string]rawQueryValue
	text                   string
	validationText         string
	validationArray        bool
	validationNoise        bool
	evidenceCTEs           []string
	evidenceCoverage       []string
	evidenceInvalid        string
	args                   []any
	projected              map[string]map[string]queryValue
	strategy               string
	probes                 []projectionProbe
	transforms             bool
	// Shared matched/coverage CTEs, before whole-result output-budget gates.
	// Only record plans populate these; aggregates cannot be paged accidentally.
	recordOrder         *queryspec.RecordOrder
	recordOrderField    queryspec.Field
	recordCTEs          []string
	recordInvalid       string
	recordPayloads      bool
	recordIntegrityText string
}

func (q *querySQL) param(v any) string {
	q.args = append(q.args, v)
	return "$" + strconv.Itoa(len(q.args))
}

// Object-member traversal, not implicit JSON Pointer array indexing. Each parent
// must be an object. Pointer escaping preserves case, dots, slashes and literal [].
func (q *querySQL) path(base string, path []string) (string, error) {
	if values, ok := q.rawValues[base]; ok {
		if value, found := values[rawPathKey(path)]; found {
			return value.sql(), nil
		}
		return "", ErrQueryPlan
	}
	if err := queryspec.ValidatePath(path); err != nil {
		return "", err
	}
	if len(path) == 0 {
		return base, nil
	}
	pointer := ""
	guards := []string{"json_type(" + base + ")='OBJECT'"}
	for i, key := range path {
		pointer += "/" + strings.ReplaceAll(strings.ReplaceAll(key, "~", "~0"), "/", "~1")
		if i < len(path)-1 {
			guards = append(guards, "json_type(json_extract("+base+","+q.param(pointer)+"))='OBJECT'")
		}
	}
	return "CASE WHEN " + strings.Join(guards, " AND ") + " THEN json_extract(" + base + "," + q.param(pointer) + ") END", nil
}

func (q *querySQL) value(base string, f QueryField) (string, string, error) {
	if v, ok := q.projected[base][fieldKey(f)]; ok {
		return v.value, v.typ, nil
	}
	j, err := q.path(base, f.Path)
	if err != nil {
		return "", "", err
	}
	typ := "json_type(" + j + ")"
	switch f.Type {
	case "string":
		return "CASE WHEN " + typ + "='VARCHAR' THEN json_extract_string(" + j + ",'') END", typ, nil
	case "boolean":
		return "CASE WHEN " + typ + "='BOOLEAN' THEN CAST(" + j + " AS BOOLEAN) END", typ, nil
	case "integer":
		// Reject decimal/exponent spellings and unsigned values beyond int64;
		// never cast a DOUBLE back into an apparently exact integer join key.
		return "CASE WHEN " + typ + " IN ('BIGINT','UBIGINT') AND regexp_full_match(CAST(" + j + " AS VARCHAR),'-?(0|[1-9][0-9]*)') THEN TRY_CAST(" + j + " AS BIGINT) END", typ, nil
	default:
		return "", "", ErrQueryPlan
	}
}

func (q *querySQL) predicate(base string, f QueryField, p QueryPredicate) (string, error) {
	literal, err := queryspec.PredicateLiteral(f, p)
	if err != nil {
		return "", err
	}
	v, typ, err := q.value(base, f)
	if err != nil {
		return "", err
	}
	if queryspec.NullaryPredicate(p.Op) {
		switch p.Op {
		case queryspec.OpNull:
			return typ + "='NULL'", nil
		case queryspec.OpMissing:
			return typ + " IS NULL", nil
		case queryspec.OpNotNull:
			return typ + " IS NOT NULL AND " + typ + "!='NULL'", nil
		}
	}
	if p.Op == queryspec.OpContains {
		return "contains((" + v + ")," + q.param(literal) + ")", nil
	}
	if p.Op == queryspec.OpPrefix {
		return "starts_with((" + v + ")," + q.param(literal) + ")", nil
	}
	if (p.Op == queryspec.OpGreater || p.Op == queryspec.OpLess) && f.Format != "" {
		cast := "DATE"
		if f.Format == "rfc3339-date-time" {
			cast = "TIMESTAMPTZ"
		}
		op := map[string]string{queryspec.OpGreater: ">", queryspec.OpLess: "<"}[p.Op]
		return "TRY_CAST((" + v + ") AS " + cast + ")" + op + "CAST(" + q.param(literal) + " AS " + cast + ")", nil
	}
	op := map[string]string{queryspec.OpEqual: "=", queryspec.OpNotEqual: "!=", queryspec.OpGreater: ">", queryspec.OpLess: "<"}[p.Op]
	if op == "" {
		return "", ErrQueryPlan
	}
	return "(" + v + ")" + op + q.param(literal), nil
}

const emptyQueryTable = `(SELECT NULL::VARCHAR tenant_id,NULL::VARCHAR collection_id,NULL::VARCHAR record_id,NULL::BIGINT revision,NULL::VARCHAR operation_id,NULL::BOOLEAN deleted,NULL::BLOB raw_bytes,NULL::VARCHAR content_hash,NULL::BLOB profile_json,NULL::BOOLEAN projection_complete WHERE FALSE)`

func compileLakeQuery(c QueryCut, catalog QueryCatalog, p QueryPlan, limits QueryLimits) (querySQL, error) {
	// Capabilities are bound again on every compile, including retries/pages.
	tables := make(map[string]TableSnapshot, len(c.tables))
	for name, s := range c.tables {
		s.selectionIDs = nil
		if ids, ok := s.selection.RecordsForQuery(c.tenant, name, p, catalog, selectionCuts(c)); ok {
			s.selectionIDs = ids
		}
		tables[name] = s
	}
	c.tables = tables
	if p.ValidateShape() != nil {
		return querySQL{}, ErrQueryPlan
	}
	if p.Version == queryspec.JoinTreeV1 {
		return compileJoinTree(c, catalog, p, limits)
	}
	q := querySQL{projectionStages: c.projectionStages}
	bad := func() (querySQL, error) { return querySQL{}, ErrQueryPlan }
	if catalog.Tenant != c.tenant || len(p.Predicates) > 16 || limits.Rows < 1 || limits.Rows > 1000 || limits.Bytes < 1 || limits.Bytes > 8<<20 {
		return bad()
	}
	if p.Mode != "records" && p.Mode != "count" && p.Mode != "sum" {
		return bad()
	}
	if len(p.GroupBy) > 4 || (len(p.GroupBy) > 0 && p.Mode == "records") {
		return bad()
	}
	if p.Output != "left" && p.Output != "right" {
		return bad()
	}
	cols := map[string]string{"left": p.Collection}
	var relation QueryRelation
	if p.Relation != "" {
		var ok bool
		relation, ok = catalog.Relations[p.Relation]
		if !ok || p.Collection != "" || len(relation.Pairs) < 1 || len(relation.Pairs) > 4 {
			return bad()
		}
		cols["left"], cols["right"] = relation.Left, relation.Right
		if relation.KeyMode != "" && relation.KeyMode != schemacatalog.ElementTupleV1 {
			return bad()
		}
	} else if p.Output != "left" {
		return bad()
	}
	// A relationship over raw JSON needs both complete source guards and both
	// key projections. Build one shared, pruned stage for those sides so the
	// immutable bucket inputs are read once and DuckDB can schedule the branches
	// together. The stage UDF retains the existing hash/JSON validation contract.
	q.coalesceRawStages = p.Relation != ""
	field := func(side, id string) (QueryField, bool) {
		col, ok := catalog.Collections[cols[side]]
		f, found := col.Fields[id]
		return f, ok && found && cols[side] != ""
	}
	for _, pred := range p.Predicates {
		if _, ok := cols[pred.Side]; !ok {
			return bad()
		}
		if _, ok := field(pred.Side, pred.Field); !ok {
			return bad()
		}
	}
	var ctes, coverage, transformChecks []string
	typed := map[string]bool{}
	sources := map[string]string{}
	usedFields := map[string][]QueryField{}
	keyTypes := map[string][]string{}
	for _, side := range []string{"left", "right"} {
		name, ok := cols[side]
		if !ok {
			continue
		}
		s, found := c.tables[name]
		if !found || name == "" {
			return bad()
		}
		if _, ok := catalog.Collections[name]; !ok {
			return bad()
		}
		var required []QueryField
		requireField := func(id string) bool {
			f, ok := field(side, id)
			if ok {
				for _, existing := range required {
					if reflect.DeepEqual(existing, f) {
						return true
					}
				}
				required = append(required, f)
			}
			return ok
		}
		for _, pair := range relation.Pairs {
			id := pair.Left
			transform := pair.LeftTransform
			if side == "right" {
				id = pair.Right
				transform = pair.RightTransform
			}
			for _, input := range schemacatalog.KeyFields(id, transform) {
				if !requireField(input) {
					return bad()
				}
			}
		}
		if p.Mode == "sum" && p.Output == side && !requireField(p.SumField) {
			return bad()
		}
		if p.Output == side {
			seen := map[string]bool{}
			for _, id := range p.GroupBy {
				f, ok := field(side, id)
				if !ok || seen[id] || f.Array != nil || len(f.Nested) != 0 || !requireField(id) {
					return bad()
				}
				seen[id] = true
			}
		}
		for _, pred := range p.Predicates {
			if pred.Side == side {
				requireField(pred.Field)
			}
		}
		source := emptyQueryTable
		if s.SnapshotID != 0 {
			source = "iceberg_scan(" + q.param(s.MetadataLocation) + ",snapshot_from_id:=" + q.param(s.SnapshotID) + ")"
		}
		base := side + "_base"
		tenant, col := q.param(c.tenant), q.param(name)
		sources[side], usedFields[side] = source, required
		delete(q.projected, "b.j")
		delete(q.rawValues, "b.j")
		projectedSource, expectedRows := q.projectionSource(source, s, c.projectedReady[side])
		pc, pg, projected, err := q.projectedSide(side, projectedSource, tenant, col, required, s, c.projectedReady[side], catalog.Collections[name].ValidateTypes, expectedRows, s.publishedFor(c.tenant, name))
		if err != nil {
			return bad()
		}
		typed[side] = projected
		if projected {
			ctes = append(ctes, pc...)
			coverage = append(coverage, pg...)
		} else {
			guard, compact, err := q.subtreeSourceChecks(side, source, tenant, col, required, s, c.projectedReady[side], catalog.Collections[name].ValidateTypes)
			if err == nil && !compact {
				guard, err = q.rawSourceChecks(side, source, tenant, col, required, catalog.Collections[name].ValidateTypes)
			}
			if err != nil {
				return bad()
			}
			coverage = append(coverage, guard)
			narrow, err := q.rawValueSide(side, source, tenant, col, required, side == p.Output)
			if err != nil {
				return bad()
			}
			ctes = append(ctes, narrow)
			if q.bindRawValues("b.j", "b.", required) != nil {
				return bad()
			}
			alias := "l"
			if side == "right" {
				alias = "r"
			}
			if q.bindRawValues(alias+".j", alias+".", required) != nil {
				return bad()
			}
		}
		var keyFields []QueryField
		if relation.KeyMode == schemacatalog.ElementTupleV1 {
			for _, pair := range relation.Pairs {
				if pair.LeftTransform != nil || pair.RightTransform != nil {
					return bad()
				}
				id := pair.Left
				if side == "right" {
					id = pair.Right
				}
				keyFields = append(keyFields, catalog.Collections[name].Fields[id])
			}
		}
		arrayFrom, conditions, err := q.arrayPredicates(base, side, catalog.Collections[name], p.Predicates, required, keyFields...)
		if err != nil {
			return bad()
		}
		keyColumns := []string{"b.id"}
		for i, pair := range relation.Pairs {
			id, transform := pair.Left, pair.LeftTransform
			if side == "right" {
				id, transform = pair.Right, pair.RightTransform
			}
			var value, typ, invalid string
			var e error
			if relation.KeyMode == schemacatalog.ElementTupleV1 {
				f := catalog.Collections[name].Fields[id]
				chain, err := arrayChain(f)
				if err != nil {
					return bad()
				}
				base := "b.j"
				if len(chain) > 0 {
					base = fmt.Sprintf("b.ae%d", len(chain)-1)
				}
				value, _, e = q.value(base, f)
				typ, invalid = f.Type, "FALSE"
			} else {
				value, typ, invalid, e = q.keyValue("b.j", id, transform, catalog.Collections[name].Fields)
			}
			if e != nil {
				return bad()
			}
			keyTypes[side] = append(keyTypes[side], typ)
			proven := q.preparedTransformCovered(side, transform, catalog.Collections[name].Fields)
			if proven {
				invalid = "FALSE"
			}
			keyColumns = append(keyColumns, fmt.Sprintf("%s key_%d", value, i), fmt.Sprintf("%s key_invalid_%d", invalid, i))
			if transform != nil && !proven {
				q.transforms = true
				transformChecks = append(transformChecks, fmt.Sprintf("(SELECT count(*) FROM %s_keyed WHERE key_invalid_%d)", side, i))
			}
		}
		if len(relation.Pairs) > 0 {
			from := base + " b"
			selectKind := "SELECT "
			if relation.KeyMode == schemacatalog.ElementTupleV1 {
				selectKind = "SELECT DISTINCT "
				from = arrayFrom + " WHERE " + strings.Join(conditions, " AND ")
			}
			ctes = append(ctes, side+"_keyed AS NOT MATERIALIZED ("+selectKind+strings.Join(keyColumns, ",")+" FROM "+from+")")
		}
		if relation.KeyMode == "" {
			ctes = append(ctes, side+"_filtered AS (SELECT DISTINCT b.id FROM "+arrayFrom+" WHERE "+strings.Join(conditions, " AND ")+")")
		}
	}
	validationCTEs := append([]string(nil), ctes...)
	ids := "SELECT id FROM left_filtered"
	if p.Relation != "" {
		var on []string
		for i := range relation.Pairs {
			if keyTypes["left"][i] != keyTypes["right"][i] {
				return bad()
			}
			on = append(on, fmt.Sprintf("l.key_%d=r.key_%d", i, i))
		}
		alias := "l"
		if p.Output == "right" {
			alias = "r"
		}
		ids = "SELECT DISTINCT " + alias + ".id FROM left_keyed l JOIN left_filtered lf ON l.id=lf.id JOIN right_keyed r ON " + strings.Join(on, " AND ") + " JOIN right_filtered rf ON r.id=rf.id"
		if relation.KeyMode == schemacatalog.ElementTupleV1 {
			// Parent existence, not row-pair enumeration: a popular array key
			// must not materialize every matching opposite-side parent pair.
			outer, inner := "left_keyed l", "right_keyed r"
			if p.Output == "right" {
				outer, inner = inner, outer
			}
			ids = "SELECT DISTINCT " + alias + ".id FROM " + outer + " WHERE EXISTS (SELECT 1 FROM " + inner + " WHERE " + strings.Join(on, " AND ") + ")"
		}
	}
	ctes = append(ctes, "matching_ids AS ("+ids+")")
	matchedColumns := "b.*"
	if !typed[p.Output] {
		var err error
		matchedColumns, err = rawMatchedColumns("b.", usedFields[p.Output])
		if err != nil {
			return bad()
		}
	}
	matched := "SELECT " + matchedColumns + " FROM " + p.Output + "_base b JOIN matching_ids m ON b.id=m.id"
	if typed[p.Output] {
		q.bindProjected("j", "", usedFields[p.Output])
	} else if q.bindRawValues("j", "", usedFields[p.Output]) != nil {
		return bad()
	}
	if p.Mode == "records" {
		q.prepareRecordPages(ctes, "SELECT b.id,b.content_hash FROM "+p.Output+"_base b JOIN matching_ids m ON b.id=m.id", sources[p.Output], coverage)
		matchedColumns = strings.Replace(matchedColumns, "b.* EXCLUDE(qn", "b.* EXCLUDE(raw,qn", 1)
		if typed[p.Output] {
			matchedColumns = "b.* EXCLUDE(raw)"
		}
		matched = "SELECT " + matchedColumns + ",r.raw_bytes raw FROM " + p.Output + "_base b JOIN matching_ids m ON b.id=m.id JOIN " + sources[p.Output] + " r ON r.record_id=b.id"
		coverage = append(coverage, "SELECT count(*) blocked FROM matched WHERE raw IS NULL OR content_hash IS DISTINCT FROM sha256(raw)")
	}
	matchedMode := "MATERIALIZED"
	if p.Mode != "records" {
		matchedMode = "NOT MATERIALIZED"
	}
	ctes = append(ctes, "matched AS "+matchedMode+" ("+matched+")", queryCoverageCTE(coverage))
	total, invalid, missing := "NULL::VARCHAR", "0::BIGINT", ""
	if len(transformChecks) > 0 {
		invalid = "(" + strings.Join(transformChecks, " + ") + ")"
	}
	if p.Relation != "" && p.Mode == "count" && len(p.Predicates) == 0 && len(p.GroupBy) == 0 {
		q.evidenceCTEs, q.evidenceCoverage, q.evidenceInvalid = validationCTEs, coverage, invalid
		q.validationArray = relation.KeyMode == schemacatalog.ElementTupleV1
		q.validationNoise = len(relation.Pairs) == 1 && catalog.Collections[relation.Left].Fields[relation.Pairs[0].Left].Type == "string" && relation.Pairs[0].LeftTransform == nil && relation.Pairs[0].RightTransform == nil
		if q.validationArray {
			q.validationText = arrayRelationshipEvidenceSQL(validationCTEs, coverage, invalid, len(relation.Pairs), q.validationNoise)
		} else {
			q.validationText = relationshipEvidenceSQL(validationCTEs, coverage, invalid, len(relation.Pairs), q.validationNoise)
		}
	}
	if p.Mode == "sum" {
		f, ok := field(p.Output, p.SumField)
		if !ok || f.Type != "integer" || f.Array != nil || len(f.Nested) != 0 {
			return bad()
		}
		v, _, err := q.value("j", f)
		if err != nil {
			return bad()
		}
		total = "CAST(sum(CAST(" + v + " AS HUGEINT)) AS VARCHAR)"
		missing = "+count(*)-count(" + v + ")"
	} else if p.SumField != "" {
		return bad()
	}
	if len(p.GroupBy) > 0 {
		var fields []QueryField
		for _, id := range p.GroupBy {
			f, _ := field(p.Output, id)
			fields = append(fields, f)
		}
		if err := q.groupQuery(ctes, fields, total, invalid, missing, limits); err != nil {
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
		gate := "FALSE"
		if p.Mode == "records" {
			gate = fmt.Sprintf("c.blocked=0 AND s.invalid=0 AND s.n<=%d AND s.bytes<=%d", limits.Rows, limits.Bytes)
		}
		ctes = append(ctes, fmt.Sprintf("output_rows AS (SELECT m.id,m.raw FROM matched m CROSS JOIN coverage c CROSS JOIN stats s WHERE %s LIMIT %d)", gate, limits.Rows+1))
		q.text = "WITH " + strings.Join(ctes, ",\n") + " SELECT c.blocked,s.n,s.bytes,s.total,s.invalid,o.id,o.raw,0::BIGINT FROM coverage c CROSS JOIN stats s LEFT JOIN output_rows o ON TRUE ORDER BY o.id"
	}
	q.strategy = "pinned_raw_json"
	for _, yes := range typed {
		if yes {
			q.strategy = "pinned_typed_scalar"
		}
	}
	if len(cols) == 2 && typed["left"] != typed["right"] {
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

// Execute never accepts SQL. A state-only preflight can eliminate unnecessary
// raw scans; it and the guarded result statement use the same captured vector.
// Main-statement guards independently recheck readiness. Returned records preserve
// the original bytes. Older/unselected projections retain the exact raw fallback.
func (r *QueryReader) Execute(ctx context.Context, cut QueryCut, catalog QueryCatalog, p QueryPlan, limits QueryLimits) (result QueryResult, resultErr error) {
	if p.OrderBy != nil {
		return result, ErrQueryPlan
	}
	resultErr = r.runCompiledQuery(ctx, cut, catalog, p, limits, func(ctx context.Context, db *sql.DB, q querySQL) error {
		var err error
		result, err = executeLakeQuery(ctx, db, q, cut, p, limits)
		return err
	})
	if resultErr != nil {
		result = QueryResult{}
	}
	return
}

// Shared execution lifetime for query results and exact relationship evidence.
// Both use identical source guards, protected snapshots and projection probes.
func (r *QueryReader) runCompiledQuery(ctx context.Context, cut QueryCut, catalog QueryCatalog, p QueryPlan, limits QueryLimits, run func(context.Context, *sql.DB, querySQL) error) (resultErr error) {
	stage := "lifetime"
	defer func() {
		if resultErr != nil {
			resultErr = withQueryStage(stage, resultErr)
		}
	}()

	if err := r.lifetime.enter(); err != nil {
		return err
	}
	defer r.lifetime.active.Done()
	if cut.reader != r || len(cut.tables) == 0 || !time.Now().Before(cut.until) {
		return ErrQueryCut
	}
	stage = "field_contracts"
	executionCut, err := r.preparedCursorCut(ctx, cut)
	if err != nil {
		return err
	}
	physicalCut, err := r.withPublishedFieldContracts(ctx, executionCut)
	if err != nil {
		return err
	}
	stage = "posting_selection"
	physicalCut, err = r.withPostingSelections(ctx, physicalCut, catalog, p)
	if err != nil {
		return err
	}
	if r.rawBaseline {
		physicalCut.tables = map[string]TableSnapshot{}
		for name, snapshot := range cut.tables {
			snapshot.projections = nil
			physicalCut.tables[name] = snapshot
		}
	}
	stage = "compile"
	q, err := compileLakeQuery(physicalCut, catalog, p, limits)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithDeadline(ctx, cut.until)
	defer cancel()
	queryTimeout := queryExecutionTimeout
	if diagnostic, ok := queryDiagnostic(ctx); ok {
		queryTimeout = diagnostic.Timeout
	}
	ctx, cancelQuery := context.WithTimeout(ctx, queryTimeout)
	defer cancelQuery()
	stage = "cut_protection"
	use, err := r.beginCutExecution(ctx, executionCut)
	if err != nil {
		return err
	}
	defer func() {
		if e := r.finishCutExecution(executionCut, use); e != nil {
			resultErr = errors.Join(resultErr, e)
		}
	}()
	stage = "engine_acquire"
	endAcquire := queryPhase(ctx, "acquire", -1)
	db, release, err := r.queryDB(ctx, cut.tenant)
	endAcquire()
	if err != nil {
		return err
	}
	defer func() { release(resultErr == nil) }()
	if len(cut.visibilityMinimum) != 0 {
		stage = "read_after_visibility"
		if err := r.verifyReadAfterWithDB(ctx, db, cut, cut.visibilityMinimum); err != nil {
			return err
		}
		// Iceberg may have committed a later write just before capture.
		// The publisher can finish verifying it during the bucket read.
		// Recheck once for this exact snapshot only, without waiting for
		// publication or advancing the protected vector.
		if r.publishedFieldContracts && !r.rawBaseline && p.Version == queryspec.JoinTreeV1 && p.Mode == "sum" && len(physicalCut.tables) == 1 && len(p.Predicates)+len(p.AnyOf)+len(p.GroupBy) == 0 {
			s := physicalCut.tables[p.Collection]
			if !s.rawIdentityVerified && s.integerTotals == nil {
				stage = "receipt_recheck"
				args, params, scopes := r.cutLookup(&physicalCut, []string{p.Collection})
				if err := r.attachCutIdentities(ctx, &physicalCut, args, params, scopes); err != nil {
					return err
				}
				if physicalCut.tables[p.Collection].integerTotals != nil {
					q, err = compileLakeQuery(physicalCut, catalog, p, limits)
					if err != nil {
						return err
					}
				}
			}
		}
	}
	stage = "source_preparation"
	// A cold compact-source coverage decision and subsequent proof validation
	// share one unfiltered scan. These tables live only for this execution; even
	// compile/probe failures clean them before releasing the reader and cut use.
	prepared := querySQL{stagedSources: map[string]string{}}
	defer func() { resultErr = errors.Join(resultErr, prepared.cleanupStages(db)) }()
	// Resolve each manifest once under the cut's existing execution protection.
	// Historical cursors retain only the descriptor, never a physical file list.
	files := map[string]string{}
	fileSelections := map[string][]projectionFileSelection{}
	for i := range q.probes {
		a := q.probes[i].snapshot.projectionArtifact
		if a == nil || a.FileCount == 0 || !validProjectionArtifact(*a, q.probes[i].snapshot) {
			continue
		}
		if files[a.Location] == "" {
			var routed bool
			for name, snapshot := range physicalCut.tables {
				if snapshot.projectionArtifact == nil || *snapshot.projectionArtifact != *a {
					continue
				}
				var fields []QueryField
				for _, column := range q.probes[i].columns {
					if column.Type == subtreeProjectionType {
						fields = append(fields, column.Fields...)
					} else {
						fields = append(fields, column.Field())
					}
				}
				// Do not prune the source of a still-required whole-source guard.
				if snapshot.fieldContracts.Covers(*a, q.probes[i].columns, fields) {
					ids, valid := snapshot.selection.RecordsForQuery(physicalCut.tenant, name, p, catalog, selectionCuts(physicalCut))
					if valid {
						files[a.Location], fileSelections[a.Location], routed, err = r.admission.prepareSelectedArtifactFiles(ctx, db, snapshot, physicalCut.tenant, name, ids, &prepared)
					}
				}
				break
			}
			if err == nil && !routed {
				files[a.Location], err = prepareArtifactFiles(ctx, db, *a, &prepared)
			}
			if err != nil {
				return err
			}
		}
		q.probes[i].snapshot.artifactFilesVariable = files[a.Location]
		q.probes[i].snapshot.artifactFileSelections = fileSelections[a.Location]
	}
	if len(files) > 0 {
		tables := make(map[string]TableSnapshot, len(physicalCut.tables))
		for name, snapshot := range physicalCut.tables {
			if a := snapshot.projectionArtifact; a != nil {
				snapshot.artifactFilesVariable = files[a.Location]
				snapshot.artifactFileSelections = fileSelections[a.Location]
			}
			tables[name] = snapshot
		}
		physicalCut.tables = tables
	}
	physicalCut.projectionStages = map[string]string{}
	loadCoverage := func(p projectionProbe) (bool, error) {
		// A complete physical group summary establishes routing without a data
		// preflight. Partial/legacy summaries still use the existing probe.
		for name, s := range physicalCut.tables {
			if s.publishedFor(physicalCut.tenant, name) && p.snapshot.projectionArtifact != nil && *s.projectionArtifact == *p.snapshot.projectionArtifact {
				var fields []QueryField
				for _, column := range p.columns {
					if column.Type == subtreeProjectionType {
						fields = append(fields, column.Fields...)
					} else {
						fields = append(fields, column.Field())
					}
				}
				if s.fieldContracts.Covers(*s.projectionArtifact, p.columns, fields) {
					return true, nil
				}
			}
		}
		if len(p.columns) == 1 && p.columns[0].Type == subtreeProjectionType {
			name, ready, err := prepareSubtreeCoverage(ctx, db, p, &prepared)
			if err == nil && ready {
				physicalCut.projectionStages[p.side] = name
			}
			return ready, err
		}
		ready, err := probeProjectionCoverage(ctx, db, []projectionProbe{p})
		return ready[p.side], err
	}
	// Pinned Parquet eagerly reads columns of an empty fallback branch. Compact
	// subtree sources must still be prepared before compilation because the
	// resulting stage is the query source. Scalar projections need no such
	// preparation: optimistically omit their raw fallback and let the guarded
	// statement validate every row on the SAME immutable snapshots. If that
	// exact validation reports incomplete projection coverage, measure only then
	// and retry with raw fallback. Corruption/type failures remain failures: a
	// positive coverage measurement cannot turn them into a retry. This removes
	// one serial remote scan per collection from the normal fully-projected path.
	var optimisticScalar []projectionProbe
	if len(q.probes) > 0 {
		endProbe := queryPhase(ctx, "projection_probe", -1)
		physicalCut.projectedReady = map[string]bool{}
		for _, p := range q.probes {
			if len(p.columns) != 1 || p.columns[0].Type != subtreeProjectionType {
				physicalCut.projectedReady[p.side] = true
				optimisticScalar = append(optimisticScalar, p)
				continue
			}
			if r.session == nil {
				physicalCut.projectedReady[p.side], err = loadCoverage(p)
			} else {
				var ready map[string]bool
				ready, err = r.session.projectionHints.coverage(ctx, cut.tenant, []projectionProbe{p}, loadCoverage)
				physicalCut.projectedReady[p.side] = ready[p.side]
			}
			if err != nil {
				break
			}
		}
		endProbe()
		if err != nil {
			return err
		}
		q, err = compileLakeQuery(physicalCut, catalog, p, limits)
		if err != nil {
			return err
		}
	}
	stage = "execute"
	switch {
	case q.strategy == "pinned_integer_total":
		defer queryPhase(ctx, "integer_total", -1)()
	case q.serialRawAggregate:
		defer queryPhase(ctx, "raw_aggregate", -1)()
	}
	resultErr = run(ctx, db, q)
	if !errors.Is(resultErr, ErrQueryCoverage) || len(optimisticScalar) == 0 || ctx.Err() != nil {
		return resultErr
	}
	// The guarded optimistic statement failed closed. Distinguish legitimate
	// lagging scalar projections from integrity/type failures. Only a measured
	// incomplete side may enable the exact raw fallback; otherwise preserve the
	// original coverage error.
	fallback := false
	endProbe := queryPhase(ctx, "projection_fallback_probe", -1)
	for _, p := range optimisticScalar {
		var ready bool
		if r.session == nil {
			ready, err = loadCoverage(p)
		} else {
			var measured map[string]bool
			measured, err = r.session.projectionHints.coverage(ctx, cut.tenant, []projectionProbe{p}, loadCoverage)
			ready = measured[p.side]
		}
		if err != nil {
			break
		}
		physicalCut.projectedReady[p.side] = ready
		fallback = fallback || !ready
	}
	endProbe()
	if err != nil {
		return err
	}
	if !fallback {
		return resultErr
	}
	q, err = compileLakeQuery(physicalCut, catalog, p, limits)
	if err != nil {
		return err
	}
	return run(ctx, db, q)
}

func executeLakeQuery(ctx context.Context, db *sql.DB, q querySQL, cut QueryCut, p QueryPlan, limits QueryLimits) (out QueryResult, resultErr error) {
	defer func() {
		if err := q.cleanupStages(db); err != nil {
			resultErr = errors.Join(resultErr, err)
		}
		if resultErr != nil {
			out = QueryResult{}
		}
	}()
	var err error
	q, err = q.checkSources(ctx, db)
	if err != nil {
		return QueryResult{}, err
	}
	if q.serialRawAggregate {
		// This scan decodes both wide Parquet columns at once. Reserve one
		// reader's decode buffers under the existing engine memory cap.
		var threads int
		if err := db.QueryRowContext(ctx, "SELECT current_setting('threads')").Scan(&threads); err != nil {
			return QueryResult{}, err
		}
		if threads > 1 {
			defer func() {
				restore, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_, err := db.ExecContext(restore, fmt.Sprintf("SET threads=%d", threads))
				resultErr = errors.Join(resultErr, err)
			}()
			if _, err := db.ExecContext(ctx, "SET threads=1"); err != nil {
				return QueryResult{}, err
			}
		}
	}
	if diagnostic, ok := queryDiagnostic(ctx); ok {
		literal := "'" + strings.ReplaceAll(diagnostic.ProfilePath, "'", "''") + "'"
		if _, err = db.ExecContext(ctx, "SET enable_profiling='json'"); err != nil {
			return QueryResult{}, err
		}
		if _, err = db.ExecContext(ctx, "SET profiling_mode='detailed'"); err != nil {
			_, _ = db.ExecContext(context.Background(), "PRAGMA disable_profiling")
			return QueryResult{}, err
		}
		if _, err = db.ExecContext(ctx, "SET profiling_output="+literal); err != nil {
			_, _ = db.ExecContext(context.Background(), "PRAGMA disable_profiling")
			return QueryResult{}, err
		}
		defer func() {
			cleanupContext, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if _, disableErr := db.ExecContext(cleanupContext, "PRAGMA disable_profiling"); disableErr != nil {
				resultErr = errors.Join(resultErr, disableErr)
			}
			if resultErr != nil {
				out = QueryResult{}
			}
		}()
	}
	defer queryPhase(ctx, "matching", -1)()
	statement, err := bindQueryStatement(q.text, q.args)
	if err != nil {
		return QueryResult{}, err
	}
	rows, err := db.QueryContext(ctx, statement.text, statement.args...)
	if err != nil {
		return QueryResult{}, err
	}
	defer rows.Close()
	result := QueryResult{Strategy: q.strategy, Snapshots: cut.Snapshots()}
	seen, received := 0, 0
	var expectedGroups int64
	for rows.Next() {
		var blocked, n, size, invalid, groups int64
		var total, id sql.NullString
		var raw []byte
		if err = rows.Scan(&blocked, &n, &size, &total, &invalid, &id, &raw, &groups); err != nil {
			return QueryResult{}, err
		}
		if invalid != 0 && q.transforms {
			return QueryResult{}, ErrQueryPlan
		}
		if blocked == -1 {
			return QueryResult{}, ErrQuerySchemaChanged
		}
		if blocked != 0 || invalid != 0 {
			return QueryResult{}, ErrQueryCoverage
		}
		if n < 0 || size < 0 {
			return QueryResult{}, ErrEvidence
		}
		if p.Mode == "records" && (n > int64(limits.Rows) || size > int64(limits.Bytes)) {
			return QueryResult{}, ErrQueryBudget
		}
		if len(p.GroupBy) > 0 && (groups > int64(limits.Rows) || size > int64(limits.Bytes)) {
			return QueryResult{}, ErrQueryBudget
		}
		if groups < 0 || (seen > 0 && groups != expectedGroups) {
			return QueryResult{}, ErrEvidence
		}
		expectedGroups = groups
		if seen > 0 && (result.Count != n || (result.Sum == nil) != (!total.Valid) || (total.Valid && *result.Sum != total.String)) {
			return QueryResult{}, ErrEvidence
		}
		result.Count = n
		if total.Valid {
			x := total.String
			result.Sum = &x
		}
		if id.Valid != (raw != nil) {
			return QueryResult{}, ErrEvidence
		}
		if id.Valid {
			received += len(raw)
			if len(p.GroupBy) > 0 {
				if err := appendQueryGroup(&result, raw, p, limits, received); err != nil {
					return QueryResult{}, err
				}
			} else {
				if p.Mode != "records" || len(result.Records) >= limits.Rows || received > limits.Bytes {
					return QueryResult{}, ErrQueryBudget
				}
				result.Records = append(result.Records, QueryRecord{ID: id.String, Raw: string(raw)})
			}
		}
		seen++
	}
	if err = rows.Err(); err != nil {
		return QueryResult{}, err
	}
	if err = ctx.Err(); err != nil {
		return QueryResult{}, err
	}
	if seen == 0 || (p.Mode == "records" && int64(len(result.Records)) != result.Count) {
		return QueryResult{}, ErrEvidence
	}
	if len(p.GroupBy) > 0 {
		if int64(len(result.Groups)) != expectedGroups {
			return QueryResult{}, ErrEvidence
		}
		if err := verifyQueryGroups(result, p); err != nil {
			return QueryResult{}, err
		}
	}
	result.Complete = true
	return result, nil
}

// Stage metadata adds no source paths, SQL, IDs or caller values to telemetry.
type queryExecutionError struct {
	stage string
	cause error
}

func (e *queryExecutionError) Error() string      { return "query " + e.stage + ": " + e.cause.Error() }
func (e *queryExecutionError) Unwrap() error      { return e.cause }
func (e *queryExecutionError) QueryStage() string { return e.stage }

func withQueryStage(stage string, err error) error {
	if err == nil {
		return nil
	}
	var prior interface{ QueryStage() string }
	if errors.As(err, &prior) {
		return err
	}
	return &queryExecutionError{stage: stage, cause: err}
}
