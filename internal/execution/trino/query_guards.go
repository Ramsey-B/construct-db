package trino

import (
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/schemacatalog"
)

func querySourceGuards(tenant string, n *queryNode, col queryspec.Collection, source string) (string, string, string, error) {
	var q queryExpressions
	tenantArg, colArg := q.param(tenant), q.param(n.name)
	bad := `tenant_id IS DISTINCT FROM ` + tenantArg + ` OR collection_id IS DISTINCT FROM ` + colArg + ` OR record_id IS NULL OR record_id='' OR revision IS NULL OR revision<1 OR operation_id IS NULL OR operation_id='' OR deleted IS NULL OR raw_bytes IS NULL OR lower(to_hex(sha256(raw_bytes))) IS DISTINCT FROM content_hash OR projection_complete IS DISTINCT FROM false OR to_utf8(from_utf8(raw_bytes)) IS DISTINCT FROM raw_bytes OR CASE WHEN deleted THEN length(raw_bytes)<>0 OR length(profile_json) IS DISTINCT FROM 0 ELSE TRY(json_parse(from_utf8(raw_bytes))) IS NULL END`
	if len(n.required) > 0 {
		versions := []string{}
		for _, v := range []string{jsonprofile.Version, jsonprofile.CardinalityVersion, jsonprofile.NumericVersion, jsonprofile.LegacyVersion, "json-record-evidence-v1"} {
			versions = append(versions, q.param(v))
		}
		// Validate provenance/shape here. Incomplete-but-valid evidence is
		// classified separately by the independent path-coverage guard.
		profile := `TRY(json_parse(from_utf8(profile_json)))`
		proof := `json_extract_scalar(` + profile + `,'$.version') NOT IN (` + strings.Join(versions, ",") + `) OR json_extract_scalar(` + profile + `,'$.source.tenant_id') IS DISTINCT FROM ` + tenantArg + ` OR json_extract_scalar(` + profile + `,'$.source.collection_id') IS DISTINCT FROM ` + colArg + ` OR json_extract_scalar(` + profile + `,'$.source.slice') IS DISTINCT FROM record_id OR json_extract_scalar(` + profile + `,'$.source.snapshot') IS DISTINCT FROM CAST(revision AS VARCHAR) OR (json_format(json_extract(` + profile + `,'$.coverage_complete')) IN ('true','false')) IS DISTINCT FROM TRUE`
		bad += ` OR (NOT deleted AND ((` + proof + `) IS DISTINCT FROM FALSE))`
	}
	integrity, err := q.statement("SELECT count(*)-count(DISTINCT record_id)+count_if((" + bad + ") IS DISTINCT FROM FALSE) FROM " + source + " CROSS JOIN query_parameters p")
	if err != nil {
		return "", "", "", err
	}
	if !col.ValidateTypes && len(n.transforms) == 0 {
		return integrity, "", "", nil
	}
	var checks queryExpressions
	var invalid []string
	if col.ValidateTypes {
		for _, id := range n.required {
			valid, e := checks.fieldContract("b.j", col.Fields[id])
			if e != nil {
				return "", "", "", e
			}
			invalid = append(invalid, "("+valid+") IS DISTINCT FROM TRUE")
		}
	}
	checkStatement := func(q *queryExpressions, invalid []string) (string, error) {
		if len(invalid) == 0 {
			return "", nil
		}
		return q.statement("SELECT count_if(" + strings.Join(invalid, " OR ") + ") FROM (SELECT " + q.jsonDocument("from_utf8(raw_bytes)") + " j FROM " + source + " WHERE NOT deleted) b CROSS JOIN query_parameters p")
	}
	contract, err := checkStatement(&checks, invalid)
	if err != nil {
		return "", "", "", err
	}
	var transforms queryExpressions
	invalid = nil
	for _, tr := range n.transforms {
		_, _, bad, e := transforms.keyValue("b.j", "", tr, col.Fields)
		if e != nil {
			return "", "", "", e
		}
		invalid = append(invalid, "coalesce("+bad+",false)")
	}
	transform, err := checkStatement(&transforms, invalid)
	return integrity, contract, transform, err
}

func nullJSON(j string) string { return "(" + j + " IS NULL OR json_format(" + j + ")='null')" }

// fieldContract checks every array member/ancestor, including nonmatching
// members. Missing and JSON null are compatible; a changed non-null shape/type
// is not. all_match stays inside the engine; no documents are sent to Go/LLMs.
func (q *queryExpressions) fieldContract(base string, f queryspec.Field) (string, error) {
	chain, err := f.ArrayChain()
	if err != nil {
		return "", err
	}
	if queryspec.ValidatePath(f.Path) != nil {
		return "", queryspec.ErrPlan
	}
	var descend func(string, int) (string, error)
	descend = func(j string, depth int) (string, error) {
		if depth == len(chain) {
			return q.contractPath(j, f.Path, func(leaf string) (string, error) {
				v, kind, e := q.value(leaf, queryspec.Field{Type: f.Type})
				if e != nil {
					return "", e
				}
				valid := "(" + kind + ")=" + q.param(f.Type)
				if f.Format != "" {
					format, err := q.formatValid(v, f)
					if err != nil {
						return "", err
					}
					valid += " AND " + format
				}
				return "(" + nullJSON(leaf) + " OR (" + valid + "))", nil
			})
		}
		return q.contractPath(j, chain[depth], func(array string) (string, error) {
			alias := fmt.Sprintf("member%d", depth)
			element, e := descend(alias, depth+1)
			if e != nil {
				return "", e
			}
			return "(" + nullJSON(array) + " OR (substr(json_format(" + array + "),1,1)='[' AND all_match(TRY_CAST(" + array + " AS ARRAY(JSON))," + alias + " -> " + element + ")))", nil
		})
	}
	return descend(base, 0)
}

func (q *queryExpressions) contractPath(j string, path []string, leaf func(string) (string, error)) (string, error) {
	if err := queryspec.ValidatePath(path); err != nil {
		return "", err
	}
	if len(path) == 0 {
		return leaf(j)
	}
	var steps []string
	for _, key := range path {
		steps = append(steps, q.param(objectStep(key)))
	}
	state := fmt.Sprintf("contract_state%d", q.lambdaID)
	q.lambdaID++
	step := state + "_step"
	valid, err := leaf(state + ".node")
	if err != nil {
		return "", err
	}
	object := "substr(json_format(" + state + ".node),1,1)='{'"
	// One stateful path walk. Recursively substituting the previous expression
	// at every ancestor causes optimizer/lambda expansion for deep documents.
	return "reduce(ARRAY[" + strings.Join(steps, ",") + "],CAST(ROW(" + j + ",true) AS ROW(node JSON,valid BOOLEAN)),(" + state + "," + step + ") -> CAST(ROW(IF(" + object + ",json_extract(" + state + ".node," + step + "),CAST(NULL AS JSON))," + state + ".valid AND (" + nullJSON(state+".node") + " OR " + object + ")) AS ROW(node JSON,valid BOOLEAN))," + state + " -> " + state + ".valid AND (" + valid + "))", nil
}

func (q *queryExpressions) keyValue(base, id string, tr *schemacatalog.KeyTransform, fields map[string]queryspec.Field) (value, typ, invalid string, err error) {
	if tr == nil {
		f, ok := fields[id]
		if !ok || f.Array != nil || len(f.Nested) > 0 {
			return "", "", "", queryspec.ErrPlan
		}
		v, _, e := q.value(base, f)
		return v, f.Type, "FALSE", e
	}
	if id != "" || tr.Validate() != nil {
		return "", "", "", queryspec.ErrPlan
	}
	values := []string{}
	bad := []string{}
	if tr.Operator == schemacatalog.SegmentKeyV1 {
		values = append(values, q.param(tr.Prefix))
	}
	for i, id := range tr.Fields {
		f, ok := fields[id]
		if !ok || f.Type != "string" || f.Array != nil || len(f.Nested) > 0 {
			return "", "", "", queryspec.ErrPlan
		}
		v, kind, e := q.value(base, f)
		if e != nil {
			return "", "", "", e
		}
		bad = append(bad, "(("+kind+") IS NOT NULL AND ("+kind+") NOT IN ('null','string'))", fmt.Sprintf("length(to_utf8(%s))>%d", v, schemacatalog.SegmentInputBytes), "strpos("+v+",chr(0))>0")
		if tr.Operator == schemacatalog.DelimiterPrefixV1 {
			pos := "strpos(" + v + "," + q.param(tr.Separator) + ")"
			bad = append(bad, pos+"<=1", pos+"=length("+v+")")
			return "substr(" + v + ",1," + pos + "-1)", "string", "(" + strings.Join(bad, " OR ") + ")", nil
		}
		bad = append(bad, "strpos("+v+","+q.param(tr.Separator)+")>0")
		if i > 0 {
			values = append(values, q.param(tr.Separator))
		}
		values = append(values, "("+v+")")
	}
	values = append(values, q.param(tr.Suffix))
	return "(" + strings.Join(values, " || ") + ")", "string", "(" + strings.Join(bad, " OR ") + ")", nil
}
