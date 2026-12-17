package schemapg

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// Plan-only fixture: minimal payloads are not executable relationships. Exercise
// the actual listing statement against competing endpoints, not a simplified OR.
func TestRelationshipNeighborIndexesPostgres(t *testing.T) {
	dsn := os.Getenv("SCHEMA_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("isolated PostgreSQL only")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	ns := fmt.Sprintf("neighbor-plan-%d", time.Now().UnixNano())
	r, _ := New(db, ns)
	if err = r.Init(ctx); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(context.Background(), `DELETE FROM json_schema.automatic_relationships WHERE namespace=$1`, ns)
	_, err = db.ExecContext(ctx, `INSERT INTO json_schema.automatic_relationships(scope,namespace,tenant,id,revision,state,input_revision,payload)
SELECT $1,$2,'t',lpad(i::text,8,'0'),1,CASE WHEN i=3 THEN 'candidate' ELSE 'system_inferred' END,'fixture-'||i,
jsonb_build_object('evidence',jsonb_build_object('definition',jsonb_build_object(
'left',jsonb_build_object('collection',CASE WHEN i IN (1,3,5) THEN 'needle' ELSE 'left-'||i END),
'right',jsonb_build_object('collection',CASE WHEN i IN (2,5) THEN 'needle' ELSE 'right-'||i END))))
FROM generate_series(1,512) i`, r.discoveryScope("t"), ns)
	if err != nil {
		t.Fatal(err)
	}
	// Production autovacuum maintains generated-column statistics. Refresh them
	// explicitly in this short-lived namespace so EXPLAIN tests endpoint access,
	// not PostgreSQL's pre-analyze one-row estimate for a brand-new scope.
	if _, err = db.ExecContext(ctx, `ANALYZE json_schema.automatic_relationships`); err != nil {
		t.Fatal(err)
	}
	rows, err := db.QueryContext(ctx, "EXPLAIN (ANALYZE,FORMAT TEXT) "+automaticRelationshipListSQL, r.discoveryScope("t"), ns, "t", "", "needle", 33)
	if err != nil {
		t.Fatal(err)
	}
	var plan strings.Builder
	for rows.Next() {
		var line string
		if err = rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"automatic_relationships_left_rank_v4", "automatic_relationships_right_rank_v4"} {
		if !strings.Contains(plan.String(), name) {
			t.Fatalf("missing endpoint lookup %s:\n%s", name, plan.String())
		}
	}
	for _, tc := range []struct {
		after, tenant, want string
		limit               int
	}{
		{"", "t", "fixture-1,fixture-2,fixture-5", 33},
		{"", "t", "fixture-1", 1},
		{"00000001", "t", "fixture-2,fixture-5", 33},
		{"00000005", "t", "", 33},
		{"", "other", "", 33},
	} {
		rows, e := db.QueryContext(ctx, automaticRelationshipListSQL, r.discoveryScope(tc.tenant), ns, tc.tenant, tc.after, "needle", tc.limit)
		if e != nil {
			t.Fatal(e)
		}
		var got []string
		for rows.Next() {
			var revision int64
			var state, input string
			var payload []byte
			var updated time.Time
			if e = rows.Scan(&revision, &state, &input, &payload, &updated); e != nil {
				t.Fatal(e)
			}
			got = append(got, input)
		}
		e = rows.Err()
		rows.Close()
		if e != nil || strings.Join(got, ",") != tc.want {
			t.Fatal(tc, got, e)
		}
	}
	t.Log("actual neighbor-list SQL uses both endpoint indexes among 512 competing pairs")
}
