package architecture

// Qualification candidate: verify old typed identities and discover old anchor
// values in one source scan. DuckLake does NOT support DELETE RETURNING.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"testing"

	"jsonstorage/internal/authority"
)

func verifiedIdentity(seen map[string]bool, want map[string]int64, id string, key int64) error {
	if key <= 0 || seen[id] || want[id] != key {
		return fmt.Errorf("%w: located parent identity mismatch", authority.ErrInvariant)
	}
	seen[id] = true
	return nil
}

// Only distinct routing values are retained. Exhausting the optimization
// budget drops the value predicate, never the complete set of buckets.
type deleteAnchors struct {
	buckets map[string]bool
	values  map[string]bool
	bytes   int
}

func (a *deleteAnchors) add(route *indexDeleteRoute, value *string) {
	bucket := "_"
	if value != nil {
		bucket = indexBucket(*value)
	}
	if !a.buckets[bucket] {
		a.buckets[bucket] = true
		route.buckets = append(route.buckets, bucket)
	}
	if value == nil {
		route.nullAnchor = true
	} else if route.anchorsComplete && !a.values[*value] {
		a.bytes += len(*value)
		if len(a.values) >= 1024 || a.bytes > 256*1024 {
			route.anchorsComplete = false
			route.anchors = nil
			a.values = nil
		} else {
			a.values[*value] = true
			route.anchors = append(route.anchors, *value)
		}
	}
}

func (x elementIndex) verifyTypedRoute(ctx context.Context, tx *sql.Tx, c scaleCatalog, tenant string, before map[string]int64, trace locationTrace) (indexDeleteRoute, error) {
	route := indexDeleteRoute{tx: tx, tenant: tenant, fingerprint: x.fingerprint(c), before: maps.Clone(before), anchorsComplete: true}
	if !x.Placement {
		return route, authority.ErrInvalid
	}
	if err := x.validate(c); err != nil {
		return route, err
	}
	var err error
	route.revision, err = indexEpoch(ctx, tx, x.Source, tenant)
	if err != nil {
		return route, err
	}
	covered, err := x.covered(ctx, tx, c, tenant, route.revision)
	if err != nil {
		return route, err
	}
	pred, args, err := locationPredicate("location", tenant, before)
	if err != nil {
		return route, err
	}
	s, _ := c.source(x.Source)
	a, _ := scaleField(s, x.Array, nil, true)
	f, _ := scaleField(s, x.Anchor, &a, false)
	b := scaleCompiler{typed: true}
	arr, _ := b.access(a, scaleIdentifier(s.Table), nil)
	anchor, _ := b.access(f, "element", &a)
	acc := deleteAnchors{buckets: map[string]bool{}, values: map[string]bool{}}
	extra := ""
	if covered {
		extra = ",to_json(list_transform(" + arr + ",element -> " + anchor + "))::VARCHAR"
	}
	err = trace.run("verify_and_route_"+s.Table, tx, func() error {
		rows, e := tx.QueryContext(ctx, "SELECT id,location"+extra+" FROM lake."+scaleIdentifier(s.Table)+" WHERE tenant=$1 AND "+pred, args...)
		if e != nil {
			return e
		}
		defer rows.Close()
		seen := map[string]bool{}
		for rows.Next() {
			var id string
			var key int64
			var anchors sql.NullString
			if extra == "" {
				e = rows.Scan(&id, &key)
			} else {
				e = rows.Scan(&id, &key, &anchors)
			}
			if e != nil {
				return e
			}
			if e = verifiedIdentity(seen, before, id, key); e != nil {
				return e
			}
			if anchors.Valid {
				var values []*string
				if e = json.Unmarshal([]byte(anchors.String), &values); e != nil {
					return e
				}
				for _, value := range values {
					acc.add(&route, value)
				}
			}
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if len(seen) != len(before) {
			return fmt.Errorf("%w: located parent missing", authority.ErrInvariant)
		}
		return nil
	})
	if err != nil {
		return route, err
	}
	route.complete = covered
	return route, nil
}

// This local-table control is intentionally NOT a DuckLake capability test.
// The retained native failure report demonstrates that backend distinction.
func TestLocalTableReturningControl(t *testing.T) {
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE parents(id VARCHAR,location BIGINT,p_items STRUCT(label VARCHAR)[])",
		"INSERT INTO parents VALUES ('null',1,NULL),('empty',2,[]),('values',3,[{'label':'active'},{'label':NULL},{'label':'active'}])",
	} {
		runSQL(t, ctx, db, q)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "DELETE FROM parents RETURNING id,location,to_json(list_transform(parents.p_items,element -> element.label))::VARCHAR")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	want := map[string]int64{"null": 1, "empty": 2, "values": 3}
	route := indexDeleteRoute{anchorsComplete: true}
	acc := deleteAnchors{buckets: map[string]bool{}, values: map[string]bool{}}
	for rows.Next() {
		var id string
		var key int64
		var body sql.NullString
		if err = rows.Scan(&id, &key, &body); err != nil {
			t.Fatal(err)
		}
		if err = verifiedIdentity(seen, want, id, key); err != nil {
			t.Fatal(err)
		}
		if body.Valid {
			var values []*string
			if err = json.Unmarshal([]byte(body.String), &values); err != nil {
				t.Fatal(err)
			}
			for _, v := range values {
				acc.add(&route, v)
			}
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if len(seen) != 3 || !route.nullAnchor || len(route.anchors) != 1 || route.anchors[0] != "active" || len(route.buckets) != 2 {
		t.Fatal(seen, route)
	}
	if verifiedIdentity(seen, want, "null", 1) == nil || verifiedIdentity(map[string]bool{}, want, "null", 9) == nil {
		t.Fatal("corrupt identity accepted")
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var n int
	if err = db.QueryRow("SELECT count(*) FROM parents").Scan(&n); err != nil || n != 3 {
		t.Fatal("rollback lost parents", n, err)
	}
}

func TestDeleteAnchorBudget(t *testing.T) {
	for _, large := range []bool{false, true} {
		route := indexDeleteRoute{anchorsComplete: true}
		acc := deleteAnchors{buckets: map[string]bool{}, values: map[string]bool{}}
		for i := 0; i < 1025; i++ {
			v := fmt.Sprintf("v%d", i)
			if large && i == 0 {
				v = string(make([]byte, 256*1024+1))
			}
			acc.add(&route, &v)
		}
		acc.add(&route, nil)
		if route.anchorsComplete || len(route.anchors) != 0 || len(route.buckets) != 17 || !route.nullAnchor {
			t.Fatal("truncated delete route", route)
		}
	}
}

func TestLocatedVerifiedRoute(t *testing.T) {
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	c, x := selectiveCatalog(t)
	x.Placement = true
	x.PhysicalIdentity = true
	for _, q := range []string{
		"ATTACH ':memory:' AS lake",
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',1)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.raw_events(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT)",
		"CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_payload VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[],location BIGINT)",
		"INSERT INTO lake.join_events VALUES ('a','null','a0','u0','',NULL,1),('a','empty','a0','u0','',[],2),('a','values','a0','u0','',[{'label':'active','state':'ready'},{'label':NULL,'state':'ready'},{'label':'active','state':'ready'}],3),('a','unicode','a0','u0','',[{'label':'é雪','state':'ready'}],4)",
		"INSERT INTO lake.raw_events SELECT tenant,id,'{}',location FROM lake.join_events",
	} {
		runSQL(t, ctx, db, q)
	}
	q, err := x.selectElements(c, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "CREATE TABLE lake.event_elements AS "+q, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "INSERT INTO lake.index_coverage VALUES (?,?,?,?,true)", x.ID, "a", 1, x.fingerprint(c)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, mutate string
		bad, stale   bool
	}{
		{name: "exact"},
		{name: "typed_wrong_id", mutate: "UPDATE lake.join_events SET id='wrong' WHERE location=1", bad: true},
		{name: "typed_duplicate", mutate: "INSERT INTO lake.join_events SELECT * FROM lake.join_events WHERE location=1", bad: true},
		{name: "missing_typed", mutate: "DELETE FROM lake.join_events WHERE location=2", bad: true},
		{name: "stale", mutate: "UPDATE lake.index_coverage SET revision=0", stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, e := db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback()
			if tc.mutate != "" {
				if _, e = tx.ExecContext(ctx, tc.mutate); e != nil {
					t.Fatal(e)
				}
			}
			before := map[string]int64{"null": 1, "empty": 2, "values": 3, "unicode": 4}
			route, e := x.verifyTypedRoute(ctx, tx, c, "a", before, nil)
			if tc.bad {
				if !errors.Is(e, authority.ErrInvariant) || route.complete {
					t.Fatal("corrupt source accepted", e)
				}
			} else {
				if e != nil {
					t.Fatal(e)
				}
				e = x.deleteLocated(ctx, tx, c, "a", 1, before, route, nil)
				if tc.stale {
					if !errors.Is(e, authority.ErrLocatorUnavailable) {
						t.Fatal("stale index admitted", e)
					}
				} else {
					if e != nil {
						t.Fatal(e)
					}
					if !route.complete || !route.nullAnchor || len(route.anchors) != 2 {
						t.Fatal("incomplete old values", route)
					}
					for _, table := range []string{"raw_events", "join_events", "event_elements"} {
						var n int
						want := 4
						if table == "event_elements" {
							want = 0
						}
						if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&n); e != nil || n != want {
							t.Fatal(table, n, e)
						}
					}
				}
			}
			if e = tx.Rollback(); e != nil {
				t.Fatal(e)
			}
			for _, table := range []string{"raw_events", "join_events", "event_elements"} {
				var n int
				if e = db.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&n); e != nil || n != 4 {
					t.Fatal("rollback changed source", table, n, e)
				}
			}
		})
	}
}
