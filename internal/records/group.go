package records

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

type GroupKey struct {
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value,omitempty"`
}

type QueryGroup struct {
	Key   GroupKey `json:"key"`
	Count int64    `json:"count"`
}

func arrayLengthValue(raw json.RawMessage) (int64, error) {
	invalid := problem("invalid_plan", "array length value must be a nonnegative integer fitting int64")
	canonical, err := CanonicalJSON(raw)
	if err != nil || len(canonical) == 0 || canonical[0] < '0' || canonical[0] > '9' {
		return 0, invalid
	}
	parts := strings.Split(string(canonical), "e")
	exp := 0
	if len(parts) == 2 {
		exp, err = strconv.Atoi(parts[1])
	}
	if err != nil || exp < 0 || len(parts[0])+exp > 19 {
		return 0, invalid
	}
	n, err := strconv.ParseInt(parts[0]+strings.Repeat("0", exp), 10, 64)
	if err != nil {
		return 0, invalid
	}
	return n, nil
}

func (c *compiler) groupQuery(a *Aggregate, from, scope string, limit int) (string, error) {
	if !c.complete {
		return "", problem("catalog_incomplete", "grouping requires complete catalog coverage to establish scalar types")
	}
	f, err := c.field(a.GroupFieldID)
	if err != nil {
		return "", err
	}
	if f.Types["object"] > 0 || f.Types["array"] > 0 {
		return "", problem("invalid_type", "grouping supports scalar, null, and missing values, not objects or arrays")
	}
	alias := "h.data"
	var parent *Field
	var element, arrayExpr string
	if a.Op == "group_records" {
		if a.ArrayFieldID != "" || a.Where != nil {
			return "", problem("invalid_plan", "group_records takes no element scope; use the plan where for record filters")
		}
	} else {
		array, err := c.field(a.ArrayFieldID)
		if err != nil {
			return "", err
		}
		expr, _, err := c.arrayAccess(array)
		if err != nil {
			return "", err
		}
		c.arrays++
		element = fmt.Sprintf("elem%d", c.arrays)
		arrayExpr = expr
		alias, parent = element+".value", &array
		child, err := c.predicate(a.Where, alias, parent, 0)
		if err != nil {
			return "", err
		}
		scope += " AND " + child
	}
	expr, typ, err := c.access(f, alias, parent)
	if err != nil {
		return "", err
	}
	// Group canonical numeric text, not DuckDB's extracted floating-point value.
	// Equivalent input numbers were canonicalized at write time. This preserves
	// exact equality even outside the DECIMAL range supported by range filters.
	numeric := c.exactNumber(f, alias, parent)
	if parent != nil {
		from += " CROSS JOIN LATERAL " + c.arrayRows(*parent, arrayExpr, element)
	}
	kind := "CASE WHEN " + typ + " IS NULL THEN 'missing' WHEN " + typ + "='NULL' THEN 'null' WHEN " + typ + " IN ('BIGINT','UBIGINT','DOUBLE') THEN 'number' WHEN " + typ + "='VARCHAR' THEN 'string' WHEN " + typ + "='BOOLEAN' THEN 'boolean' ELSE 'unsupported' END"
	value := "CASE WHEN " + typ + " IN ('BIGINT','UBIGINT','DOUBLE') THEN " + numeric + " WHEN " + typ + " IS NULL OR " + typ + "='NULL' THEN NULL ELSE json_extract_string(" + expr + ",'$') END"
	inner := "SELECT " + kind + " AS key_type," + value + " AS key_value" + from + " WHERE " + scope
	return "SELECT key_type,key_value,count(*) AS group_count FROM (" + inner + ") grouped GROUP BY key_type,key_value ORDER BY group_count DESC,key_type,key_value NULLS FIRST LIMIT " + c.bind(limit+1), nil
}

// Conservative expansion estimate over the explicit dataset scope, before any
// record/element predicate. Repeated quantifiers count the same array again.
// Length checks do not unnest and therefore do not consume this element budget.
func (s *Store) estimateArrayWork(ctx context.Context, fields []Field, from, scope string, args []any) (int64, error) {
	return s.estimateArrayWorkWithPrefix(ctx, fields, "", from, scope, args)
}

func (s *Store) estimateArrayWorkWithPrefix(ctx context.Context, fields []Field, prefix, from, scope string, args []any) (int64, error) {
	if len(fields) == 0 {
		return 0, nil
	}
	c := compiler{args: append([]any{}, args...)}
	parts := make([]string, 0, len(fields))
	for _, f := range fields {
		expr, typ, err := c.access(f, "h.data", nil)
		if err != nil {
			return 0, err
		}
		parts = append(parts, "CASE WHEN "+typ+"='ARRAY' THEN json_array_length("+expr+") ELSE 0 END")
	}
	var total int64
	err := s.db.QueryRowContext(ctx, prefix+"SELECT COALESCE(sum("+strings.Join(parts, "+")+"),0)"+from+" WHERE "+scope, c.args...).Scan(&total)
	return total, err
}

func (s *Store) readGroups(ctx context.Context, query string, args []any, limit int) ([]QueryGroup, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := []QueryGroup{}
	size := 0
	for rows.Next() {
		var g QueryGroup
		var value sql.NullString
		if err = rows.Scan(&g.Key.Type, &value, &g.Count); err != nil {
			return nil, err
		}
		if len(groups) == limit {
			return nil, problem("budget_exceeded", "group count exceeds max_groups; narrow the scope or increase the bounded limit")
		}
		switch g.Key.Type {
		case "missing":
		case "null":
			g.Key.Value = json.RawMessage("null")
		case "string":
			g.Key.Value, err = json.Marshal(value.String)
		case "number", "boolean":
			if !value.Valid || !json.Valid([]byte(value.String)) {
				return nil, fmt.Errorf("invalid exact group key")
			}
			g.Key.Value = json.RawMessage(value.String)
		default:
			return nil, problem("invalid_type", "group key is not a supported scalar")
		}
		if err != nil {
			return nil, err
		}
		size += len(g.Key.Value) + 128
		if size > 4*1024*1024 {
			return nil, problem("result_too_large", "group result exceeds 4 MiB; narrow the filter")
		}
		groups = append(groups, g)
	}
	return groups, rows.Err()
}
