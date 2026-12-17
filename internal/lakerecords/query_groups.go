package lakerecords

import (
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"

	"jsonstorage/internal/queryspec"
)

// Group keys preserve type and missing/null distinctions. JSON integer values
// stay RawMessage, never float64. A mismatch with the catalog type rejects the
// complete grouped answer rather than silently omitting records or merging types.
type QueryGroupKey = queryspec.GroupKey
type QueryGroup = queryspec.Group

func (q *querySQL) groupQuery(ctes []string, fields []QueryField, total, invalid, missing string, limits QueryLimits) error {
	var selectKeys, groupKeys, keys, bad []string
	for i, f := range fields {
		v, typ, err := q.value("j", f)
		if err != nil {
			return err
		}
		value, state := fmt.Sprintf("g%dv", i), fmt.Sprintf("g%ds", i)
		selectKeys = append(selectKeys, v+" "+value, "CASE WHEN "+typ+" IS NULL THEN 'missing' WHEN "+typ+"='NULL' THEN 'null' ELSE 'value' END "+state)
		groupKeys = append(groupKeys, value, state)
		keys = append(keys, "struct_pack(type := "+q.param(f.Type)+",state := "+state+",value := to_json("+value+"))")
		bad = append(bad, "("+typ+" IS NOT NULL AND "+typ+"<>'NULL' AND ("+v+") IS NULL)")
	}
	// Reduce each matched parent once. Keep whole-source transform checks
	// outside the groups so an empty result cannot hide a bad source.
	grandTotal := "NULL::VARCHAR"
	if missing != "" {
		grandTotal = "CAST(sum(CAST(total AS HUGEINT)) AS VARCHAR)"
	}
	ctes = append(ctes,
		"group_input AS NOT MATERIALIZED (SELECT *,"+strings.Join(selectKeys, ",")+" FROM matched)",
		"group_values AS MATERIALIZED (SELECT "+strings.Join(groupKeys, ",")+",count(*) n,"+total+" total,count(*) FILTER(WHERE "+strings.Join(bad, " OR ")+")"+missing+" invalid_rows FROM group_input GROUP BY "+strings.Join(groupKeys, ",")+")",
		"group_payloads AS MATERIALIZED (SELECT CAST(to_json(["+strings.Join(keys, ",")+"]) AS VARCHAR) id,encode(CAST(to_json(struct_pack(keys := ["+strings.Join(keys, ",")+"],count := n,sum := total)) AS VARCHAR)) raw FROM group_values)",
		"stats AS (SELECT CAST(coalesce(sum(n),0) AS BIGINT) n,"+grandTotal+" total,"+invalid+" + coalesce(sum(invalid_rows),0) invalid FROM group_values)",
		"group_stats AS (SELECT count(*) ngroups,coalesce(sum(octet_length(raw)),0) bytes FROM group_payloads)",
		fmt.Sprintf("output_rows AS (SELECT g.* FROM group_payloads g CROSS JOIN coverage c CROSS JOIN stats s CROSS JOIN group_stats gs WHERE c.blocked=0 AND s.invalid=0 AND gs.ngroups<=%d AND gs.bytes<=%d LIMIT %d)", limits.Rows, limits.Bytes, limits.Rows+1),
	)
	q.text = "WITH " + strings.Join(ctes, ",\n") + " SELECT c.blocked,s.n,gs.bytes,s.total,s.invalid,o.id,o.raw,gs.ngroups FROM coverage c CROSS JOIN stats s CROSS JOIN group_stats gs LEFT JOIN output_rows o ON TRUE ORDER BY o.id"
	return nil
}

func appendQueryGroup(out *QueryResult, raw []byte, plan QueryPlan, limits QueryLimits, received int) error {
	if len(out.Groups) >= limits.Rows || received > limits.Bytes {
		return ErrQueryBudget
	}
	var group QueryGroup
	if json.Unmarshal(raw, &group) != nil || group.Count <= 0 || len(group.Keys) != len(plan.GroupBy) || (plan.Mode == "sum") != (group.Sum != nil) {
		return ErrEvidence
	}
	for _, key := range group.Keys {
		if key.State == "missing" || key.State == "null" {
			if string(key.Value) != "null" {
				return ErrEvidence
			}
			continue
		}
		if key.State != "value" {
			return ErrEvidence
		}
		switch key.Type {
		case "string":
			var v string
			if len(key.Value) == 0 || key.Value[0] != '"' || json.Unmarshal(key.Value, &v) != nil {
				return ErrEvidence
			}
		case "boolean":
			if string(key.Value) != "true" && string(key.Value) != "false" {
				return ErrEvidence
			}
		case "integer":
			if _, err := strconv.ParseInt(string(key.Value), 10, 64); err != nil {
				return ErrEvidence
			}
		default:
			return ErrEvidence
		}
	}
	out.Groups = append(out.Groups, group)
	return nil
}

func verifyQueryGroups(result QueryResult, plan QueryPlan) error {
	count := new(big.Int)
	sum := new(big.Int)
	seen := map[string]bool{}
	for _, group := range result.Groups {
		key, _ := json.Marshal(group.Keys)
		if seen[string(key)] {
			return ErrEvidence
		}
		seen[string(key)] = true
		count.Add(count, big.NewInt(group.Count))
		if plan.Mode == "sum" {
			n, ok := new(big.Int).SetString(*group.Sum, 10)
			if !ok {
				return ErrEvidence
			}
			sum.Add(sum, n)
		}
	}
	if !count.IsInt64() || count.Int64() != result.Count {
		return ErrEvidence
	}
	if plan.Mode == "sum" && result.Count > 0 && (result.Sum == nil || sum.String() != *result.Sum) {
		return ErrEvidence
	}
	return nil
}
