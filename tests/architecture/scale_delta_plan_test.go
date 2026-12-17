package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

type deltaElement struct {
	Tenant, Parent                       string
	Ordinal                              int64
	Bucket, Account, Owner, Label, State string
}

func TestDeltaParentFilter(t *testing.T) {
	c, x := selectiveCatalog(t)
	q, err := x.selectElements(c, " AND r.id=$2")
	if err != nil || !strings.Contains(q, `FROM (SELECT * FROM lake.`) || strings.Index(q, "r.id=$2") > strings.Index(q, "UNNEST(") {
		t.Fatal("delta expands before parent filtering", q, err)
	}
	q, err = x.selectElements(c, "")
	if err != nil || strings.Contains(q, "FROM (SELECT *") {
		t.Fatal("backfill changed", q, err)
	}
}

func selectiveDeltaPlans(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) {
	t.Helper()
	args, params := []any{"a"}, []string{}
	expected := map[string]deltaElement{}
	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("s%d", i)
		args = append(args, id)
		params = append(params, fmt.Sprintf("$%d", i+2))
		labels, states := []string{}, []string{}
		label := fmt.Sprintf("item-%d", (i/6)%10000)
		switch i % 6 {
		case 0:
			labels, states = []string{label}, []string{"ready"}
		case 1:
			labels, states = []string{label, label}, []string{"ready", "ready"}
		case 2:
			labels, states = []string{label, fmt.Sprintf("other-%d", (i/6)%10000)}, []string{"other", "ready"}
		}
		for j, label := range labels {
			expected[fmt.Sprintf("%s/%d", id, j+1)] = deltaElement{"a", id, int64(j + 1), indexBucket(label), fmt.Sprintf("a%d", i%4), fmt.Sprintf("u%d", (i/4)%25000), label, states[j]}
		}
	}
	for pass, prefilter := range []bool{false, true, true, false} {
		q, err := x.selectElementsPlan(c, " AND r.id IN ("+strings.Join(params, ",")+")", prefilter)
		if err != nil {
			t.Fatal(err)
		}
		path := fmt.Sprintf("/tmp/selective-delta-plan-%d.json", pass)
		runSQL(t, ctx, db, "SET enable_profiling='json'")
		runSQL(t, ctx, db, "SET profiling_output="+quote(path))
		start := time.Now()
		rows, err := db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]deltaElement{}
		for rows.Next() {
			var e deltaElement
			if err := rows.Scan(&e.Tenant, &e.Parent, &e.Ordinal, &e.Bucket, &e.Account, &e.Owner, &e.Label, &e.State); err != nil {
				rows.Close()
				t.Fatal(err)
			}
			key := fmt.Sprintf("%s/%d", e.Parent, e.Ordinal)
			if _, exists := got[key]; exists {
				rows.Close()
				t.Fatal("duplicate element identity")
			}
			got[key] = e
		}
		err = rows.Err()
		rows.Close()
		elapsed := time.Since(start)
		runSQL(t, ctx, db, "PRAGMA disable_profiling")
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatal("delta element-set mismatch", err, len(got), len(expected))
		}
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		profile := map[string]any{}
		if err := json.Unmarshal(body, &profile); err != nil {
			t.Fatal(err)
		}
		operators := []any{}
		var walk func(map[string]any)
		walk = func(node map[string]any) {
			if name, ok := node["operator_name"].(string); ok {
				operators = append(operators, map[string]any{"name": name, "cardinality": node["operator_cardinality"], "details": node["extra_info"]})
			}
			children, _ := node["children"].([]any)
			for _, child := range children {
				if m, ok := child.(map[string]any); ok {
					walk(m)
				}
			}
		}
		walk(profile)
		scaleLog(t, "SELECTIVE_DELTA_PLAN", map[string]any{"pass": pass, "prefilter": prefilter, "parents_requested": 64, "elements": len(got), "elapsed_us": elapsed.Microseconds(), "operators": operators})
	}
}
