package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

type queryValue struct{ value, typ string }
type projectionProbe struct {
	side          string
	snapshot      TableSnapshot
	columns       []scalarProjection
	validateTypes bool
	prepared      bool // exact prepared artifact selected, not a routing hint
}

func projectionMissing(columns []scalarProjection, validateTypes bool) string {
	var terms []string
	for _, p := range columns {
		terms = append(terms, "("+projectionNeedsRaw(p.Alias+"_s", validateTypes)+")")
	}
	return strings.Join(terms, " OR ")
}

func projectionNeedsRaw(state string, validateTypes bool) string {
	missing := state + " IS NULL OR " + state + "=0"
	// The v1 missing state also represents a non-object ancestor. It cannot
	// establish compatibility with a lagging schema without reading the raw path.
	if validateTypes {
		missing += " OR " + state + "=1"
	}
	return missing
}

func probeProjectionCoverage(ctx context.Context, db *sql.DB, probes []projectionProbe) (map[string]bool, error) {
	ready := map[string]bool{}
	for _, probe := range probes {
		var n int64
		statement, args := projectionCoverageQuery(probe)
		if err := db.QueryRowContext(ctx, statement, args...).Scan(&n); err != nil {
			return nil, err
		}
		ready[probe.side] = n == 0
	}
	return ready, nil
}

// Preflight and execution must inspect the same immutable projection population.
// An exactly bound scalar artifact already carries the state columns; probing
// the raw Iceberg table first would require a second source/file-plan traversal.
// This is routing only. Execution still checks counts, uniqueness, identity and
// every selected value proof, including rows excluded by the user's predicate.
func projectionCoverageQuery(probe projectionProbe) (string, []any) {
	source := "iceberg_scan(?,snapshot_from_id:=?)"
	args := []any{probe.snapshot.MetadataLocation, probe.snapshot.SnapshotID}
	artifact := probe.snapshot.projectionArtifact
	if artifact != nil && validProjectionArtifact(*artifact, probe.snapshot) {
		// v1 excludes subtree groups; v2 carries their states and native typed
		// values. Both versions retain the same state-only preflight columns.
		scalar := true
		for _, column := range probe.columns {
			scalar = scalar && column.Type != subtreeProjectionType
		}
		if scalar || artifact.Version == queryspec.TypedArtifactVersion {
			var artifactArgs []any
			prepared := artifactReadSource(probe.snapshot, func(v any) string { artifactArgs = append(artifactArgs, v); return "?" })
			if prepared != "" {
				source, args = prepared, artifactArgs
			}
		}
	}
	return "SELECT count(*) FROM " + source + " WHERE NOT deleted AND (" + projectionMissing(probe.columns, probe.validateTypes) + ")", args
}

func fieldKey(f QueryField) string { b, _ := json.Marshal(f); return string(b) }

func (q *querySQL) bindProjected(base, prefix string, fields []QueryField) {
	if q.projected == nil {
		q.projected = map[string]map[string]queryValue{}
	}
	values := map[string]queryValue{}
	for i, f := range fields {
		values[fieldKey(f)] = queryValue{fmt.Sprintf("%sqv_%d", prefix, i), fmt.Sprintf("%sqt_%d", prefix, i)}
	}
	q.projected[base] = values
}

// The artifact is an execution optimization only. It is selected after the
// ordinary compiler has nominated scalar projections and only for an exact
// snapshot/layout binding. Any incomplete/corrupt artifact fails the unchanged
// source guards; lag simply leaves the raw Iceberg projection path in use.
func (q *querySQL) projectionSource(raw string, snapshot TableSnapshot, ready bool) (string, int64) {
	if !ready || snapshot.projectionArtifact == nil || !validProjectionArtifact(*snapshot.projectionArtifact, snapshot) {
		return raw, -1
	}
	source := artifactReadSource(snapshot, q.param)
	if source == "" {
		return raw, -1
	}
	q.artifactProjected = true
	return source, snapshot.projectionArtifact.RowCount
}

func (q *querySQL) invalidScalarProjection(p scalarProjection) string {
	v, s, h := p.Alias, p.Alias+"_s", p.Alias+"_h"
	return "(" + s + " IS NULL AND (" + v + " IS NOT NULL OR " + h + " IS NOT NULL)) OR (deleted AND (" + s + " IS NOT NULL OR " + v + " IS NOT NULL OR " + h + " IS NOT NULL)) OR (NOT deleted AND " + s + " IS NOT NULL AND (" + s + " NOT IN (0,1,2,3,4) OR " + h + " IS DISTINCT FROM " + q.projectionProof(p, "") + " OR (" + s + "=4 AND " + v + " IS NULL) OR (" + s + "<>4 AND " + v + " IS NOT NULL)))"
}

// The exact-cut raw identity receipt already proves one row per record.
// Validate inline scalar evidence and sum the same protected rows in one
// streaming pass while the current cut's separate artifact is being built.
// Incomplete inline coverage still goes through the usual raw fallback.
func (q querySQL) inlineCollectionSum(side, source, tenant, collection string, snapshot TableSnapshot, p scalarProjection, validateTypes bool) querySQL {
	q.strategy = "pinned_typed_scalar"
	q.probes = append(q.probes, projectionProbe{side: side, snapshot: snapshot, columns: []scalarProjection{p}, validateTypes: validateTypes})
	identity := rawSourceIdentityGuard(tenant, collection) + " OR content_hash IS NULL OR NOT regexp_full_match(content_hash,'[0-9a-f]{64}')"
	state := p.Alias + "_s"
	bad := "count(*) FILTER(WHERE " + identity + " OR " + q.invalidScalarProjection(p) + " OR (NOT deleted AND (" + projectionNeedsRaw(state, validateTypes) + ")))"
	blocked := bad
	if validateTypes {
		blocked = "CASE WHEN " + bad + "<>0 THEN 1 WHEN count(*) FILTER(WHERE NOT deleted AND " + state + "=3)>0 THEN -1 ELSE 0 END"
	}
	q.text = "SELECT " + blocked + ",count(*) FILTER(WHERE NOT deleted),0::HUGEINT," +
		"CAST(sum(CAST(" + p.Alias + " AS HUGEINT)) FILTER(WHERE NOT deleted AND " + state + "=4) AS VARCHAR)," +
		"count(*) FILTER(WHERE NOT deleted AND " + state + " IS DISTINCT FROM 4),NULL::VARCHAR,NULL::BLOB,0::BIGINT FROM " + source
	return q
}

// Use scalar columns only when ALL fields used on this side are registered.
// Unsupported/unselected fields and correlated arrays retain the qualified raw
// compiler. Mixed-generation rows use a separate, filterable raw-fallback scan.
func (q *querySQL) projectedSide(side, source, tenant, col string, fields []QueryField, snapshot TableSnapshot, ready, validateTypes bool, expectedRows int64, published bool) ([]string, []string, bool, error) {
	if ctes, guards, ok, err := q.preparedArraySide(side, source, tenant, col, fields, snapshot, ready, validateTypes, published); ok || err != nil {
		return ctes, guards, ok, err
	}
	layout := snapshot.projections
	if len(fields) == 0 || len(layout) == 0 {
		return nil, nil, false, nil
	}
	var selected []scalarProjection
	for _, f := range fields {
		found := false
		for _, p := range layout {
			if p.Matches(f) {
				selected = append(selected, p)
				found = true
				break
			}
		}
		if !found {
			return nil, nil, false, nil
		}
	}
	// The first (routing) compile can still be raw; only suppress contract work
	// when execution actually selected this exact protected prepared artifact.
	if ready && expectedRows >= 0 && snapshot.projectionArtifact != nil && snapshot.fieldContracts.Covers(*snapshot.projectionArtifact, selected, fields) {
		validateTypes = false
	}
	q.probes = append(q.probes, projectionProbe{side: side, snapshot: snapshot, columns: selected, validateTypes: validateTypes, prepared: ready && expectedRows >= 0})
	scope, base, fallback := side+"_scope", side+"_base", side+"_raw_fallback"
	if published && ready && expectedRows >= 0 && snapshot.fieldContracts.Covers(*snapshot.projectionArtifact, selected, fields) {
		// No empty raw join, CASE fallback, or materialization fence: native
		// column predicates can reach Parquet on the protected publication.
		values := []string{"record_id id", "revision", "content_hash", "NULL::BLOB raw", "NULL::JSON j"}
		for i, p := range selected {
			typ := map[string]string{"string": "VARCHAR", "boolean": "BOOLEAN", "integer": "BIGINT"}[p.Type]
			values = append(values, fmt.Sprintf("%s qv_%d,CASE %s_s WHEN 1 THEN NULL WHEN 2 THEN 'NULL' WHEN 4 THEN '%s' END qt_%d", p.Alias, i, p.Alias, typ, i))
		}
		ctes := []string{base + " AS NOT MATERIALIZED (SELECT " + strings.Join(values, ",") + " FROM " + source + " WHERE " + preparedRowScope(snapshot, tenant, col) + selectionPredicate(snapshot.selectionIDs, q.param) + ")"}
		q.bindProjected("b.j", "b.", fields)
		alias := "l"
		if side == "right" {
			alias = "r"
		}
		q.bindProjected(alias+".j", alias+".", fields)
		return ctes, nil, true, nil
	}
	columns := queryspec.ProjectionIdentityColumns()
	var bad, values, mismatches []string
	for i, p := range selected {
		v, s, h := p.Alias, p.Alias+"_s", p.Alias+"_h"
		columns = append(columns, v, s, h)
		bad = append(bad, q.invalidScalarProjection(p))
		rawValue, rawType, err := q.value("f.j", fields[i])
		if err != nil {
			return nil, nil, false, err
		}
		needsRaw := projectionNeedsRaw("s."+s, validateTypes)
		values = append(values, fmt.Sprintf("CASE WHEN %s THEN %s ELSE s.%s END qv_%d", needsRaw, rawValue, v, i))
		typeName := map[string]string{"string": "VARCHAR", "boolean": "BOOLEAN", "integer": "BIGINT"}[p.Type]
		values = append(values, fmt.Sprintf("CASE WHEN %s THEN %s ELSE CASE s.%s WHEN 1 THEN NULL WHEN 2 THEN 'NULL' WHEN 3 THEN 'MISMATCH' WHEN 4 THEN '%s' END END qt_%d", needsRaw, rawType, s, typeName, i))
		mismatches = append(mismatches, s+"=3")
	}
	ctes := []string{scope + " AS MATERIALIZED (SELECT " + strings.Join(columns, ",") + " FROM " + source + ")"}
	if ready {
		bad = append(bad, "(NOT deleted AND ("+projectionMissing(selected, validateTypes)+"))")
	}
	identity := `tenant_id IS DISTINCT FROM ` + tenant + ` OR collection_id IS DISTINCT FROM ` + col + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR content_hash IS NULL OR NOT regexp_full_match(content_hash,'[0-9a-f]{64}') OR projection_complete IS DISTINCT FROM false`
	population := "0"
	if expectedRows >= 0 {
		population = fmt.Sprintf("abs(count(*)-%d)", expectedRows)
	}
	coverage := []string{"SELECT " + population + "+count(*)-count(DISTINCT record_id)+count(*) FILTER(WHERE " + identity + " OR " + strings.Join(bad, " OR ") + ") blocked FROM " + scope}
	if ready {
		ctes = append(ctes, fallback+" AS MATERIALIZED (SELECT NULL::VARCHAR id,NULL::BIGINT revision,NULL::BOOLEAN original_valid,NULL::JSON j,NULL::JSON[] profile WHERE FALSE)")
	} else {
		doc, err := q.rawQueryDocument(fields, queryProfileEvidence)
		if err != nil {
			return nil, nil, false, err
		}
		q.validateRawPayload = true
		ctes = append(ctes, fallback+" AS MATERIALIZED (SELECT record_id id,revision,lake_raw_valid(raw_bytes,content_hash,deleted) original_valid,TRY_CAST("+doc+" AS JSON) j,"+queryProfileEvidence+" profile FROM "+source+" WHERE NOT deleted AND ("+projectionMissing(selected, validateTypes)+"))")
	}
	if validateTypes {
		// Valid proofs bind these states to the committed record revision. Check
		// every live row, including rows that the user's filter would exclude.
		coverage = append(coverage, "SELECT CASE WHEN count(*) FILTER(WHERE NOT deleted AND ("+strings.Join(mismatches, " OR ")+"))>0 THEN -1 ELSE 0 END blocked FROM "+scope)
		guard, err := q.schemaContractGuard(fallback, fields)
		if err != nil {
			return nil, nil, false, err
		}
		coverage = append(coverage, guard)
	}
	guardCTEs, guards, err := q.rawQueryCoverage(fallback, fields, tenant, col)
	if err != nil {
		return nil, nil, false, err
	}
	ctes = append(ctes, guardCTEs...)
	coverage = append(coverage, guards...)
	coverage = append(coverage, "SELECT count(*) blocked FROM "+fallback+" WHERE original_valid IS DISTINCT FROM TRUE")
	ctes = append(ctes, base+" AS MATERIALIZED (SELECT s.record_id id,s.revision,s.content_hash,NULL::BLOB raw,NULL::JSON j,"+strings.Join(values, ",")+" FROM "+scope+" s LEFT JOIN "+fallback+" f ON s.record_id=f.id WHERE NOT s.deleted AND s.tenant_id="+tenant+" AND s.collection_id="+col+")")
	q.bindProjected("b.j", "b.", fields)
	if validateTypes {
		var invalid []string
		for i, f := range fields {
			if f.Format == "" {
				continue
			}
			check, err := q.formatMismatch(fmt.Sprintf("b.qv_%d", i), f)
			if err != nil {
				return nil, nil, false, err
			}
			invalid = append(invalid, check)
		}
		if len(invalid) > 0 {
			coverage = append(coverage, "SELECT CASE WHEN count(*) FILTER(WHERE "+strings.Join(invalid, " OR ")+")>0 THEN -1 ELSE 0 END blocked FROM "+base+" b")
		}
	}
	alias := "l"
	if side == "right" {
		alias = "r"
	}
	q.bindProjected(alias+".j", alias+".", fields)
	return ctes, coverage, true, nil
}
