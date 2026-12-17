package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func TestIndexDeleteRouteValidation(t *testing.T) {
	for _, v := range []string{"", "00", "g", "x' OR true", "__"} {
		if validIndexBucket(v) {
			t.Fatal("invalid bucket", v)
		}
	}
	c, x := selectiveCatalog(t)
	x.Placement = true
	for _, r := range []indexDeleteRoute{{}, {complete: true, tenant: "other"}, {complete: true, tenant: "a", revision: 2, fingerprint: x.fingerprint(c)}} {
		if e := x.deleteLocated(context.Background(), nil, c, "a", 1, nil, r, nil); !errors.Is(e, authority.ErrLocatorUnavailable) {
			t.Fatal("unproved route admitted", e)
		}
	}
}

// ABBA comparisons use the same source snapshot and roll back EVERY deletion.
// Cases include absent elements, null child anchors, duplicates, and broad fanout.
func selectiveDeleteRouting(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) {
	t.Helper()
	cases := []struct {
		name       string
		ids        []string
		want       []string
		nullAnchor bool
	}{
		{"single_bucket", []string{"s300006", "s300007"}, []string{indexBucket("item-1")}, false},
		{"empty_arrays", []string{"s300003", "s300004"}, nil, false},
		{"null_anchor", []string{"null-anchor-probe"}, []string{"_"}, true},
	}
	_, scatter := locatedChanges(1)
	broad := []string{}
	for _, d := range scatter {
		broad = append(broad, d.ID)
	}
	cases = append(cases, struct {
		name       string
		ids        []string
		want       []string
		nullAnchor bool
	}{"scattered", broad, nil, false})
	for _, tc := range cases {
		for pass, routed := range []bool{false, true, true, false} {
			tx, e := db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			func() {
				defer tx.Rollback()
				if tc.nullAnchor {
					if _, e = tx.ExecContext(ctx, `INSERT INTO lake.join_events VALUES ('a','null-anchor-probe','a0','u7','null probe',[{'label':NULL,'state':'ready'}],900000000)`); e != nil {
						t.Fatal(e)
					}
					q, e := x.selectElements(c, " AND r.location=900000000")
					if e != nil {
						t.Fatal(e)
					}
					if _, e = tx.ExecContext(ctx, "INSERT INTO lake.event_elements "+q, "a"); e != nil {
						t.Fatal(e)
					}
				}
				before := map[string]int64{}
				for _, id := range tc.ids {
					var key int64
					if e = tx.QueryRowContext(ctx, "SELECT location FROM lake.join_events WHERE tenant='a' AND id=?", id).Scan(&key); e != nil {
						t.Fatal(e)
					}
					before[id] = key
				}
				route, e := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
				if e != nil || !route.complete {
					t.Fatal("prepare route", e)
				}
				if tc.name != "scattered" && !reflect.DeepEqual(route.buckets, tc.want) {
					t.Fatal("wrong old buckets", tc.name, route.buckets, tc.want)
				}
				pred, args, e := locationPredicate("parent_location", "a", before)
				if e != nil {
					t.Fatal(e)
				}
				var total, removed int64
				if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements").Scan(&total); e != nil {
					t.Fatal(e)
				}
				if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements WHERE tenant=$1 AND "+pred, args...).Scan(&removed); e != nil {
					t.Fatal(e)
				}
				path := fmt.Sprintf("/tmp/delete-route-%s-%d.json", tc.name, pass)
				files := 0
				found := false // No profile exists when a proven-empty route skips DELETE.
				elapsed := time.Duration(0)
				trace := locationTrace(func(label string, tx *sql.Tx, work func() error) error {
					if _, e := tx.ExecContext(ctx, "SET enable_profiling='json'"); e != nil {
						return e
					}
					if _, e := tx.ExecContext(ctx, "SET profiling_output="+quote(path)); e != nil {
						return e
					}
					start := time.Now()
					e := work()
					elapsed = time.Since(start)
					if _, off := tx.ExecContext(ctx, "PRAGMA disable_profiling"); e == nil {
						e = off
					}
					if e != nil {
						return e
					}
					body, e := os.ReadFile(path)
					if e != nil {
						return e
					}
					var p map[string]any
					if e = json.Unmarshal(body, &p); e != nil {
						return e
					}
					files, found = locatorFiles(p)
					return nil
				})
				if routed {
					e = x.deleteLocated(ctx, tx, c, "a", route.revision, before, route, trace)
				} else {
					e = trace.run("legacy", tx, func() error {
						_, e := tx.ExecContext(ctx, "DELETE FROM lake.event_elements WHERE tenant=$1 AND "+pred, args...)
						return e
					})
				}
				if e != nil {
					t.Fatal(e)
				}
				var remaining, target int64
				if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements").Scan(&remaining); e != nil {
					t.Fatal(e)
				}
				if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.event_elements WHERE tenant=$1 AND "+pred, args...).Scan(&target); e != nil {
					t.Fatal(e)
				}
				if target != 0 || remaining != total-removed {
					t.Fatal("delete set mismatch", tc.name, total, removed, remaining, target)
				}
				if routed && tc.name == "single_bucket" && (!found || files != 1) {
					t.Fatal("single bucket did not prune", files, found)
				}
				if routed && tc.name == "empty_arrays" && files != 0 {
					t.Fatal("empty route scanned files", files)
				}
				scaleLog(t, "INDEX_DELETE_ROUTE", map[string]any{"case": tc.name, "pass": pass, "routed": routed, "buckets": route.buckets, "files": files, "file_metric_found": found, "deleted_elements": removed, "delete_us": elapsed.Microseconds()})
			}()
		}
	}
	// A usable coverage marker cannot be advanced using stale/incomplete routing.
	for _, kind := range []string{"incomplete", "epoch", "definition", "tenant", "transaction", "parents"} {
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		var oldKey int64
		if e = tx.QueryRowContext(ctx, "SELECT location FROM lake.join_events WHERE tenant='a' AND id='s300006'").Scan(&oldKey); e != nil {
			t.Fatal(e)
		}
		before := map[string]int64{"s300006": oldKey}
		route, e := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
		if e != nil {
			t.Fatal(e)
		}
		switch kind {
		case "incomplete":
			route.complete = false
		case "epoch":
			route.revision++
		case "definition":
			route.fingerprint = "wrong"
		case "tenant":
			route.tenant = "other"
		case "transaction":
			route.tx = nil
		case "parents":
			route.before = nil
		}
		revision, e := indexEpoch(ctx, tx, x.Source, "a")
		if e != nil {
			t.Fatal(e)
		}
		e = x.maintainLocated(ctx, tx, c, "a", before, before, route, nil)
		if !errors.Is(e, authority.ErrLocatorUnavailable) {
			tx.Rollback()
			t.Fatal("unproved route accepted", kind, e)
		}
		got, e := indexEpoch(ctx, tx, x.Source, "a")
		tx.Rollback()
		if e != nil || got != revision {
			t.Fatal("rejected route advanced coverage", kind, e, got, revision)
		}
	}
	// A stale index remains stale: source publication may continue, but routing
	// must retain typed fallback rather than bless an incompletely maintained index.
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "UPDATE lake.index_coverage SET complete=false"); e != nil {
		t.Fatal(e)
	}
	var oldKey int64
	if e = tx.QueryRowContext(ctx, "SELECT location FROM lake.join_events WHERE tenant='a' AND id='s300006'").Scan(&oldKey); e != nil {
		t.Fatal(e)
	}
	before := map[string]int64{"s300006": oldKey}
	route, e := x.prepareDeleteRoute(ctx, tx, c, "a", before, nil)
	if e != nil || route.complete {
		t.Fatal("stale route usable", e)
	}
	if e = x.maintainLocated(ctx, tx, c, "a", before, before, route, nil); e != nil {
		t.Fatal(e)
	}
	r, e := x.routeSnapshot(ctx, tx, c, selectivePlan(0), "a", false)
	if e != nil || !strings.HasPrefix(r.Name, "fallback") {
		t.Fatal("stale index not fallback", r.Name, e)
	}
	t.Log("INDEX_DELETE_ROUTING_CHECKS_COMPLETE")
}
