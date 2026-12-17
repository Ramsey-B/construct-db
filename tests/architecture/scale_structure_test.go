package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
)

// Merge only type descriptors, never raw payloads. Distinct descriptors bound
// retained memory independently of rows; heterogeneous incompatible types stop
// this prototype rather than silently coercing values or losing distinctions.
func scaleMergeShape(a, b any, depth int) (any, error) {
	if depth > 32 {
		return nil, fmt.Errorf("schema too deep")
	}
	if a == nil {
		return b, nil
	}
	if b == nil {
		return a, nil
	}
	if s, ok := a.(string); ok && s == "NULL" {
		return b, nil
	}
	if s, ok := b.(string); ok && s == "NULL" {
		return a, nil
	}
	switch x := a.(type) {
	case string:
		if y, ok := b.(string); ok && x == y {
			return a, nil
		}
	case []any:
		if y, ok := b.([]any); ok && len(x) == 1 && len(y) == 1 {
			v, err := scaleMergeShape(x[0], y[0], depth+1)
			return []any{v}, err
		}
	case map[string]any:
		if y, ok := b.(map[string]any); ok {
			out := map[string]any{}
			for k, v := range x {
				out[k] = v
			}
			for k, v := range y {
				merged, err := scaleMergeShape(out[k], v, depth+1)
				if err != nil {
					return nil, err
				}
				out[k] = merged
			}
			return out, nil
		}
	}
	return nil, fmt.Errorf("incompatible inferred types")
}
func scaleStructure(t *testing.T, ctx context.Context, db *sql.DB) string {
	t.Helper()
	rows, err := db.QueryContext(ctx, "SELECT DISTINCT json_structure(data)::VARCHAR FROM ingest LIMIT 65")
	if err != nil {
		t.Fatal(err)
	}
	var merged any
	count := 0
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			t.Fatal(err)
		}
		count++
		if count > 64 || len(raw) > 64<<10 {
			t.Fatal("schema complexity limit")
		}
		var shape any
		if err := json.Unmarshal([]byte(raw), &shape); err != nil {
			t.Fatal(err)
		}
		merged, err = scaleMergeShape(merged, shape, 0)
		if err != nil {
			t.Fatal(err)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(merged)
	if err != nil || len(b) > 64<<10 {
		t.Fatal("merged schema limit", err)
	}
	return string(b)
}
func TestScaleShapeMerge(t *testing.T) {
	var a, b any
	_ = json.Unmarshal([]byte(`{"x":"VARCHAR","items":["NULL"]}`), &a)
	_ = json.Unmarshal([]byte(`{"items":[{"v":"VARCHAR"}],"optional":"NULL"}`), &b)
	got, err := scaleMergeShape(a, b, 0)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(got)
	if string(raw) != `{"items":[{"v":"VARCHAR"}],"optional":"NULL","x":"VARCHAR"}` {
		t.Fatal(string(raw))
	}
	if _, err := scaleMergeShape("VARCHAR", "BIGINT", 0); err == nil {
		t.Fatal("numeric strings coerced")
	}
}
