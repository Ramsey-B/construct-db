package lakerecords

import (
	"encoding/json"
	"fmt"
	"strings"
)

type rawQueryValue struct{ value, guard string }

func (v rawQueryValue) sql() string {
	if v.guard == "" {
		return v.value
	}
	return "CASE WHEN " + v.guard + " THEN " + v.value + " END"
}

func rawPathKey(path []string) string {
	if len(path) == 0 {
		return "[]"
	}
	b, _ := json.Marshal(path)
	return string(b)
}

// Retain referenced leaves/array containers and object-traversal ancestors.
// Missing JSON and JSON null remain distinct list slots.
func rawQueryPaths(fields []QueryField) ([][]string, error) {
	paths := [][]string{}
	seen := map[string]bool{}
	for _, f := range fields {
		path := f.Path
		if f.Array != nil {
			path = f.Array
		}
		var validation querySQL
		if _, err := validation.path("j", path); err != nil {
			return nil, err
		}
		for i := 1; i <= len(path); i++ {
			p := path[:i]
			key := rawPathKey(p)
			if !seen[key] {
				seen[key] = true
				paths = append(paths, p)
			}
		}
		if len(path) == 0 && !seen["[]"] {
			seen["[]"] = true
			paths = append(paths, []string{})
		}
	}
	return paths, nil
}

// Disposable query-time values, not a durable format or a field-universe limit.
// Full source validation precedes execution on the same protected snapshot.
func (q *querySQL) rawValueSide(side, source, tenant, col string, fields []QueryField, materialize bool) (string, error) {
	paths, err := rawQueryPaths(fields)
	if err != nil {
		return "", err
	}
	values, root := "NULL::JSON[]", "NULL::VARCHAR"
	input := "decode(raw_bytes)"
	from := source + " WHERE NOT deleted AND tenant_id=" + tenant + " AND collection_id=" + col
	if stage := q.stagedSources[side]; stage != "" {
		input, from = "doc", stage+" WHERE NOT deleted"
	} else {
		for _, f := range fields {
			if f.Array != nil {
				return "", ErrQueryPlan // Array matching requires validated staging.
			}
		}
		// The raw source checks already proved selected-path coverage on this
		// immutable cut. Matching does not need to reread the profile column.
		input, err = q.rawQueryDocument(fields, "")
		if err != nil {
			return "", err
		}
	}
	if len(paths) > 0 {
		pointers := []string{}
		for _, path := range paths {
			pointer := ""
			for _, key := range path {
				pointer += "/" + strings.ReplaceAll(strings.ReplaceAll(key, "~", "~0"), "/", "~1")
			}
			pointers = append(pointers, q.param(pointer))
		}
		// json_extract accepts VARCHAR. A preceding VARCHAR->JSON cast would
		// parse every document twice in the same expression pipeline. Malformed
		// raw JSON has already failed the source check on this immutable cut.
		values = "json_extract(" + input + ",[" + strings.Join(pointers, ",") + "])"
		root = `regexp_extract(` + input + `,'^[ \t\r\n]*([^ \t\r\n])',1)`
	}
	mode := "NOT MATERIALIZED"
	if materialize {
		// The output base is consumed by matching and result construction. Other
		// sides feed one keyed branch only; forcing each of them into its own
		// materialized pipeline multiplies DuckDB's minimum operator allocation.
		mode = "MATERIALIZED"
	}
	return side + "_base AS " + mode + " (SELECT record_id id,revision,content_hash,NULL::BLOB raw,NULL::JSON j," + root + " qr," + values + " qn FROM " + from + ")", nil
}

func (q *querySQL) bindRawValues(base, prefix string, fields []QueryField) error {
	return q.bindRawColumns(base, prefix+"qr", prefix+"qn", fields)
}

func (q *querySQL) bindRawColumns(base, root, nodes string, fields []QueryField) error {
	paths, err := rawQueryPaths(fields)
	if err != nil {
		return err
	}
	indexes := map[string]int{}
	for i, path := range paths {
		indexes[rawPathKey(path)] = i + 1
	}
	values := map[string]rawQueryValue{}
	for _, path := range paths {
		value := fmt.Sprintf("%s[%d]", nodes, indexes[rawPathKey(path)])
		guard := ""
		if len(path) > 0 {
			guards := []string{root + "='{'"}
			for i := 1; i < len(path); i++ {
				guards = append(guards, fmt.Sprintf("json_type(%s[%d])='OBJECT'", nodes, indexes[rawPathKey(path[:i])]))
			}
			guard = strings.Join(guards, " AND ")
		}
		values[rawPathKey(path)] = rawQueryValue{value: value, guard: guard}
	}
	if q.rawValues == nil {
		q.rawValues = map[string]map[string]rawQueryValue{}
	}
	q.rawValues[base] = values
	return nil
}

// Drop a consumed array container without moving any existing field slots.
// Scalar fields and their traversal ancestors keep their original JSON values;
// JSON null and missing SQL NULL are never collapsed.
func compactRawNodes(nodes string, all, keep []QueryField) (string, error) {
	paths, err := rawQueryPaths(all)
	if err != nil {
		return "", err
	}
	retained, err := rawQueryPaths(keep)
	if err != nil {
		return "", err
	}
	wanted := map[string]bool{}
	for _, p := range retained {
		wanted[rawPathKey(p)] = true
	}
	values := make([]string, len(paths))
	for i, p := range paths {
		values[i] = "NULL::JSON"
		if wanted[rawPathKey(p)] {
			values[i] = fmt.Sprintf("%s[%d]", nodes, i+1)
		}
	}
	return "[" + strings.Join(values, ",") + "]::JSON[]", nil
}

// Arrays have already served as witnesses when parent IDs are matched. Output
// aggregates/grouping use scalar fields only; raw records are fetched separately.
func rawMatchedColumns(prefix string, fields []QueryField) (string, error) {
	var scalars []QueryField
	for _, f := range fields {
		if f.Array == nil {
			scalars = append(scalars, f)
		}
	}
	nodes, err := compactRawNodes(prefix+"qn", fields, scalars)
	if err != nil {
		return "", err
	}
	return prefix + "* EXCLUDE(qn)," + nodes + " AS qn", nil
}

func (q *querySQL) extractRawNodes(base string, fields []QueryField) (string, error) {
	paths, err := rawQueryPaths(fields)
	if err != nil {
		return "", err
	}
	if len(paths) == 0 {
		return "[]::JSON[]", nil
	}
	pointers := []string{}
	for _, path := range paths {
		pointer := ""
		for _, key := range path {
			pointer += "/" + strings.ReplaceAll(strings.ReplaceAll(key, "~", "~0"), "/", "~1")
		}
		pointers = append(pointers, q.param(pointer))
	}
	return "json_extract(" + base + ",[" + strings.Join(pointers, ",") + "])", nil
}
