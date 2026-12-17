package lakerecords

import (
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

func hasTypedArtifact(s TableSnapshot) bool {
	return s.projectionArtifact != nil && s.projectionArtifact.Version == queryspec.TypedArtifactVersion && validProjectionArtifact(*s.projectionArtifact, s)
}

func typedFieldValue(prefix string, i int, f QueryField) queryValue {
	typ := map[string]string{"string": "VARCHAR", "integer": "BIGINT", "boolean": "BOOLEAN"}[f.Type]
	return queryValue{fmt.Sprintf("%sf%d_v", prefix, i), fmt.Sprintf("CASE %sf%d_s WHEN 1 THEN NULL WHEN 2 THEN 'NULL' WHEN 4 THEN '%s' END", prefix, i, typ)}
}

// A positive preflight is only a routing hint. Without admitted publication AND
// selected-field evidence, population, identity, revision and complete typed-group
// proofs are checked on execution, including filtered-out parents. Published
// reads instead rely on writer validation and the protected immutable file set.
func (q *querySQL) preparedArraySide(side, source, tenant, col string, fields []QueryField, snapshot TableSnapshot, ready, validateTypes, published bool) ([]string, []string, bool, error) {
	if !ready || !hasTypedArtifact(snapshot) {
		return nil, nil, false, nil
	}
	var p scalarProjection
	for _, candidate := range snapshot.projections {
		if candidate.CoversSubtree(fields) {
			p = candidate
			break
		}
	}
	if p.Alias == "" {
		return nil, nil, false, nil
	}
	if snapshot.fieldContracts.Covers(*snapshot.projectionArtifact, []scalarProjection{p}, fields) {
		validateTypes = false
	}
	trusted := published && snapshot.fieldContracts.Covers(*snapshot.projectionArtifact, []scalarProjection{p}, fields)
	q.probes = append(q.probes, projectionProbe{side: side, snapshot: snapshot, columns: []scalarProjection{p}, prepared: true})
	scope, base := side+"_scope", side+"_base"
	v, st, h := p.Alias+"_t", p.Alias+"_s", p.Alias+"_h"
	columns := append(queryspec.ProjectionIdentityColumns(), v, st, h)
	materialization := "MATERIALIZED"
	if trusted {
		materialization = "NOT MATERIALIZED"
	}
	ctes := []string{scope + " AS " + materialization + " (SELECT " + strings.Join(columns, ",") + " FROM " + source + ")"}
	identity := `tenant_id IS DISTINCT FROM ` + tenant + ` OR collection_id IS DISTINCT FROM ` + col + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR content_hash IS NULL OR NOT regexp_full_match(content_hash,'[0-9a-f]{64}') OR projection_complete IS DISTINCT FROM false`
	bad := "(deleted AND (" + v + " IS NOT NULL OR " + st + " IS NOT NULL OR " + h + " IS NOT NULL)) OR (NOT deleted AND (" + st + " IS DISTINCT FROM 4 OR " + v + " IS NULL OR " + h + " IS DISTINCT FROM " + q.typedProjectionProof(p) + "))"
	coverage := []string{fmt.Sprintf("SELECT abs(count(*)-%d)+count(*)-count(DISTINCT record_id)+count(*) FILTER(WHERE %s OR %s) blocked FROM %s", snapshot.projectionArtifact.RowCount, identity, bad, scope)}
	if trusted {
		coverage = nil
	}
	if validateTypes {
		var invalid []string
		for _, f := range fields {
			if f.Format == "" {
				continue
			}
			check, err := q.typedFormatMismatch(p, f, v)
			if err != nil {
				return nil, nil, false, err
			}
			invalid = append(invalid, check)
		}
		if len(invalid) > 0 {
			coverage = append(coverage, "SELECT CASE WHEN count(*) FILTER(WHERE NOT deleted AND ("+strings.Join(invalid, " OR ")+"))>0 THEN -1 ELSE 0 END blocked FROM "+scope)
		}
	}
	values := []string{"record_id id", "revision", "content_hash", "NULL::BLOB raw", "NULL::JSON j", v + " qa"}
	for i, f := range fields {
		value := queryValue{"NULL::" + (scalarProjection{Type: f.Type}).SQLType(), "NULL::VARCHAR"}
		if f.Array == nil {
			for j, pf := range p.Fields {
				if queryspec.SameProjectionField(f, pf) {
					value = typedFieldValue(v+".", j, f)
				}
			}
		}
		values = append(values, fmt.Sprintf("%s qv_%d,%s qt_%d", value.value, i, value.typ, i))
	}
	selection := ""
	if trusted {
		selection = selectionPredicate(snapshot.selectionIDs, q.param)
	}
	ctes = append(ctes, base+" AS "+materialization+" (SELECT "+strings.Join(values, ",")+" FROM "+scope+" WHERE "+preparedRowScope(snapshot, tenant, col)+selection+")")
	if q.preparedArrays == nil {
		q.preparedArrays = map[string]scalarProjection{}
	}
	q.preparedArrays[base] = p
	q.bindProjected("b.j", "b.", fields)
	alias := "l"
	if side == "right" {
		alias = "r"
	}
	q.bindProjected(alias+".j", alias+".", fields)
	q.arrayArtifactProjected = true
	return ctes, coverage, true, nil
}

// UNNEST native lists; do not decode JSON or join independent occurrences.
// Ancestor structs remain in the row, so every tuple/predicate uses the same
// witness and parents with duplicate matches are deduplicated by existing SQL.
func (q *querySQL) preparedArrayFrom(source string, p scalarProjection, chain [][]string, fields []QueryField) (string, error) {
	node, err := queryspec.TypedProjectionTree(p)
	if err != nil {
		return "", err
	}
	from, parent := source+" b", "b.qa"
	for depth, path := range chain {
		node = node.Child(path)
		if node == nil {
			return "", ErrQueryPlan
		}
		alias := fmt.Sprintf("ae%d", depth)
		from = "(SELECT b.*,unnest(" + parent + "." + node.Alias + ".items) AS " + alias + " FROM " + from + ") b"
		parent = "b." + alias
		if q.projected == nil {
			q.projected = map[string]map[string]queryValue{}
		}
		values := map[string]queryValue{}
		for _, i := range node.Fields {
			// The catalog may encode empty Nested as nil while the persisted
			// registry encodes []. Coverage already treats them as equivalent;
			// bind the caller's actual field key using that same identity rule.
			for _, f := range fields {
				if queryspec.SameProjectionField(f, p.Fields[i]) {
					values[fieldKey(f)] = typedFieldValue(parent+".", i, f)
				}
			}
		}
		q.projected[parent] = values
	}
	return from, nil
}
