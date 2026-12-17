package trino

import (
	"fmt"
	"strings"

	"jsonstorage/internal/queryspec"
)

// Only native-syntax-validated JSON reaches this check. Tokens are whole quoted
// strings (including escaped quotes/backslashes), optional member colons, and
// container boundaries. The fold counts decoded occurrences of ONE member at
// depth one, saturating at two. Braces/colons inside strings never affect depth.
// This is necessary on Trino 483: SQL/JSON keyvalue drops duplicates, while MAP
// casts reject duplicates in unrelated members. No document crosses into Go.
const coverageTokens = `"(?:[^"\\]|\\.)*"\s*:?|[{}\[\]]`

func (q *queryExpressions) uniqueMember(parent, key string) string {
	tokens := q.param(coverageTokens)
	member := q.param(key)
	return "CASE WHEN substr(json_format(" + parent + "),1,1)='{' THEN reduce(regexp_extract_all(json_format(" + parent + ")," + tokens + "),CAST(ROW(0,0) AS ROW(depth INTEGER,hits INTEGER)),(cs,ct) -> CAST(ROW(cs.depth+CASE WHEN ct IN ('{','[') THEN 1 WHEN ct IN ('}',']') THEN -1 ELSE 0 END,least(2,cs.hits+CASE WHEN cs.depth=1 AND ends_with(ct,':') THEN IF(json_extract_scalar(substr(ct,1,length(ct)-1),'$')=" + member + ",1,0) ELSE 0 END)) AS ROW(depth INTEGER,hits INTEGER)),cs -> cs.hits)<=1 ELSE TRUE END"
}

func (q *queryExpressions) pathCoverage(base string, path []string) (string, error) {
	if err := queryspec.ValidatePath(path); err != nil {
		return "", err
	}
	checks := []string{"TRUE"}
	for i, key := range path {
		parent, err := q.path(base, path[:i])
		if err != nil {
			return "", err
		}
		checks = append(checks, q.uniqueMember(parent, key))
	}
	return "(" + strings.Join(checks, " AND ") + ")", nil
}

func (q *queryExpressions) fieldCoverage(base string, f queryspec.Field) (string, error) {
	chain, err := f.ArrayChain()
	if err != nil {
		return "", err
	}
	var descend func(string, int) (string, error)
	descend = func(base string, depth int) (string, error) {
		if depth == len(chain) {
			return q.pathCoverage(base, f.Path)
		}
		container, err := q.pathCoverage(base, chain[depth])
		if err != nil {
			return "", err
		}
		array, err := q.path(base, chain[depth])
		if err != nil {
			return "", err
		}
		alias := fmt.Sprintf("coverage_index%d", depth)
		// ARRAY(JSON) casts normalize object members on Trino 483 and lose
		// duplicates. Extract by ordinal from the original array instead.
		element, err := descend("json_extract("+array+",'$[' || CAST("+alias+" AS VARCHAR) || ']')", depth+1)
		if err != nil {
			return "", err
		}
		// Non-arrays are determinate missing here. A separate type-contract
		// check reports shape drift; coverage cannot swallow or relabel it.
		length := "json_array_length(" + array + ")"
		indices := "CASE WHEN " + length + ">0 THEN sequence(BIGINT '0'," + length + "-1) ELSE CAST(ARRAY[] AS ARRAY(BIGINT)) END"
		return "(" + container + " AND all_match(" + indices + "," + alias + " -> " + element + "))", nil
	}
	return descend(base, 0)
}

// Executed only after every source passes integrity. An incomplete profile is
// recoverable only for known discovery-budget/duplicate reasons; its sampled
// field list is never used as evidence for the requested paths.
func queryCoverageGuard(n *queryNode, col queryspec.Collection, source string) (string, error) {
	if len(n.required) == 0 {
		return "", nil
	}
	var q queryExpressions
	checks := []string{q.recoverableProfile("json_extract(b.profile,'$.incomplete_reasons')")}
	for _, id := range n.required {
		valid, err := q.fieldCoverage("b.j", col.Fields[id])
		if err != nil {
			return "", err
		}
		checks = append(checks, valid)
	}
	profile := "json_parse(from_utf8(profile_json))"
	// CASE is intentional: SQL AND/OR is not a short-circuit contract. Complete
	// evidence bypasses the lexical fold, even if the optimizer inlines this CTE.
	return q.statement("SELECT count_if(CASE WHEN json_format(json_extract(b.profile,'$.coverage_complete'))='true' THEN false ELSE (" + strings.Join(checks, " AND ") + ") IS DISTINCT FROM TRUE END) FROM (SELECT " + q.jsonDocument("from_utf8(raw_bytes)") + " j," + profile + " profile FROM " + source + " WHERE NOT deleted) b CROSS JOIN query_parameters p")
}

func (q *queryExpressions) recoverableProfile(reasons string) string {
	allowed := []string{}
	for _, reason := range queryspec.RecoverableProfileReasons() {
		allowed = append(allowed, q.param(reason))
	}
	return "substr(json_format(" + reasons + "),1,1)='[' AND json_size(" + reasons + ",'$')>0 AND all_match(TRY_CAST(" + reasons + " AS ARRAY(JSON)),reason -> substr(json_format(reason),1,1)='\"' AND json_extract_scalar(reason,'$') IN (" + strings.Join(allowed, ",") + "))"
}
