package lakerecords

import (
	"encoding/json"
	"fmt"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"strings"
)

// Keep only the exact JSON evidence queried by coverage checks, parsing the large
// per-record profile once. Field summaries/examples belong in the schema catalog,
// not every materialized execution row. JSON values retain their original types.
const queryProfileEvidence = `json_extract(TRY_CAST(decode(profile_json) AS JSON),['/version','/source','/coverage_complete','/incomplete_reasons'])`

// Explicit columns also avoid materializing unrelated physical projections. The
// original profile length remains available for the deleted-row integrity guard.
const rawQueryScopeColumns = `tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,projection_complete,octet_length(profile_json) profile_bytes,` + queryProfileEvidence + ` profile`

// Positive counts are integrity failures; -1 is a referenced schema mismatch.
// Never sum the sentinel with ordinary counts (they could cancel). Integrity
// failures take precedence and must not become schema-refresh opportunities.
func queryCoverageCTE(checks []string) string {
	if len(checks) == 0 {
		return "coverage AS (SELECT 0::BIGINT blocked)"
	}
	return "coverage AS (SELECT CASE WHEN max(blocked)>0 THEN sum(greatest(blocked,0)) WHEN min(blocked)<0 THEN -1 ELSE 0 END blocked FROM (" + strings.Join(checks, " UNION ALL ") + ") c)"
}

func (q *querySQL) schemaContractGuard(base string, fields []QueryField) (string, error) {
	if len(fields) == 0 {
		return "SELECT 0 blocked", nil
	}
	if _, err := queryspec.NewFieldContract(fields); err != nil {
		return "", err
	}
	spec, err := json.Marshal(fields)
	if err != nil {
		return "", err
	}
	q.validateContracts = true
	return "SELECT CASE WHEN count(*) FILTER (WHERE j IS NOT NULL AND NOT lake_query_contract(CAST(j AS VARCHAR)," + q.param(string(spec)) + "))>0 THEN -1 ELSE 0 END blocked FROM " + base, nil
}

// Materialize the incomplete-profile population BEFORE correlated path checks.
// SQL OR is not a short-circuit guarantee: decorrelation otherwise builds nested
// validation intermediates even for rows whose complete profile already proves
// their paths unambiguous. Identity/version evidence is still checked on all rows.
func (q *querySQL) rawQueryCoverage(base string, required []QueryField, tenant, col string) ([]string, []string, error) {
	guard := q.rawCoveragePredicate(required, tenant, col)
	if len(required) == 0 {
		return nil, []string{"SELECT count(*) blocked FROM " + base + " WHERE " + guard}, nil
	}
	ctes, incomplete, err := q.rawIncompleteCoverage(base, required)
	if err != nil {
		return nil, nil, err
	}
	return ctes, []string{"SELECT count(*) blocked FROM " + base + " WHERE " + guard, incomplete}, nil
}

func (q *querySQL) rawCoveragePredicate(required []QueryField, tenant, col string) string {
	// Raw sources use the combined original-byte validator before this guard;
	// projected fallbacks already use TRY_CAST, whose NULL rejects bad syntax.
	guard := "j IS NULL"
	if len(required) == 0 {
		return guard
	}
	// v1/v2/v3/v4 and compact record evidence share path-ambiguity guarantees.
	// Numeric authority comes from the collection catalog, not a row profile.
	guard += ` OR (json_extract_string(profile[1],'') IN (` + q.param(jsonprofile.Version) + `,` + q.param(jsonprofile.CardinalityVersion) + `,` + q.param(jsonprofile.NumericVersion) + `,` + q.param(jsonprofile.LegacyVersion) + `,` + q.param(RecordEvidenceVersion) + `)) IS DISTINCT FROM TRUE OR json_extract_string(profile[2],'/tenant_id') IS DISTINCT FROM ` + tenant + ` OR json_extract_string(profile[2],'/collection_id') IS DISTINCT FROM ` + col + ` OR json_extract_string(profile[2],'/slice') IS DISTINCT FROM id OR json_extract_string(profile[2],'/snapshot') IS DISTINCT FROM CAST(revision AS VARCHAR)`
	guard += ` OR (profile[3] IN ('true'::JSON,'false'::JSON)) IS DISTINCT FROM TRUE`
	return guard
}

func (q *querySQL) rawIncompleteCoverage(base string, required []QueryField) ([]string, string, error) {
	checks := []string{rawCoverageRecoverable}
	for _, f := range required {
		check, err := q.fieldCoverage("j", f)
		if err != nil {
			return nil, "", err
		}
		checks = append(checks, check)
	}
	incomplete := base + "_incomplete"
	ctes := []string{incomplete + ` AS MATERIALIZED (SELECT j,profile FROM ` + base + ` WHERE profile[3]='false'::JSON)`}
	return ctes, "SELECT count(*) blocked FROM " + incomplete + " WHERE (" + strings.Join(checks, " AND ") + ") IS DISTINCT FROM TRUE", nil
}

// unambiguousPath checks the actual raw document, not the profiler's sampled
// field list. Every requested object member must occur at most once, including
// ancestors. Missing members and non-object parents are determinate missing
// values under the compiler's object-only traversal semantics. Duplicate keys
// in unrelated branches do not make this path ambiguous.
func (q *querySQL) unambiguousPath(base string, path []string) (string, error) {
	var validation querySQL
	if _, err := validation.path(base, path); err != nil {
		return "", err
	}
	checks := []string{"TRUE"}
	for i, key := range path {
		parent, err := q.path(base, path[:i])
		if err != nil {
			return "", err
		}
		checks = append(checks, "CASE WHEN json_type("+parent+")='OBJECT' THEN len(list_filter(json_keys("+parent+"), coverage_key -> coverage_key="+q.param(key)+"))<=1 ELSE TRUE END")
	}
	return "(" + strings.Join(checks, " AND ") + ")", nil
}

// fieldCoverage includes every element, not only elements passing predicates.
// Otherwise a duplicate in a non-matching element could manufacture an accepted
// empty result. Array-container ancestors are checked independently as well.
func (q *querySQL) fieldCoverage(base string, f QueryField) (string, error) {
	chain, err := arrayChain(f)
	if err != nil {
		return "", err
	}
	return q.nestedFieldCoverage(base, chain, f.Path, 0)
}

func (q *querySQL) nestedFieldCoverage(base string, chain [][]string, path []string, depth int) (string, error) {
	if len(chain) == 0 {
		return q.unambiguousPath(base, path)
	}
	container, err := q.unambiguousPath(base, chain[0])
	if err != nil {
		return "", err
	}
	array, err := q.path(base, chain[0])
	if err != nil {
		return "", err
	}
	alias := fmt.Sprintf("coverage_element%d", depth)
	element, err := q.nestedFieldCoverage(alias+".value", chain[1:], path, depth+1)
	if err != nil {
		return "", err
	}
	return "(" + container + " AND NOT EXISTS (SELECT 1 FROM json_each(CASE WHEN json_type(" + array + ")='ARRAY' THEN " + array + " ELSE '[]'::JSON END) " + alias + " WHERE NOT " + element + "))", nil
}

// A structural summary is a discovery budget, not the query's field universe.
// The v1 profiler validates full-record UTF-8 and Unicode escapes BEFORE its
// bounded walk. Only known walk-budget/duplicate failures allow an independent
// path check; malformed/unknown evidence never silently authorizes a query.
var rawCoverageRecoverable = `(
 json_type(profile[4])='ARRAY'
 AND json_array_length(profile[4])>0
 AND len(list_filter(json_extract(profile[4],'$[*]'), reason ->
   json_type(reason) IS DISTINCT FROM 'VARCHAR'
   OR json_extract_string(reason,'') NOT IN ('` + strings.Join(queryspec.RecoverableProfileReasons(), "','") + `')
 ))=0)`
