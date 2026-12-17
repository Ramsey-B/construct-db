package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

// Coprime permutation: all 7,680 IDs are distinct, and each 64-row batch
// reaches across the original 50 source files. Never derive real IDs this way.
func skewFreshID(batch, row int) int { return ((batch*64 + row) * 15427) % 1000000 }

func TestFreshScatter(t *testing.T) {
	seen := map[int]bool{}
	for b := 0; b < 120; b++ {
		files := map[int]bool{}
		for j := 0; j < 64; j++ {
			i := skewFreshID(b, j)
			if seen[i] {
				t.Fatal("repeated ID", b, j, i)
			}
			seen[i] = true
			files[i/20000] = true
		}
		if len(files) < 49 {
			t.Fatal("not scattered", b, len(files))
		}
	}
}

func skewDeleteComparison(t *testing.T, ctx context.Context, p locatedPublisher, batch []selectiveDelta) {
	ids := []string{}
	for _, d := range batch {
		ids = append(ids, d.ID)
	}
	before, err := p.locator.Resolve(ctx, p.x.Source, "a", 1, ids)
	if err != nil {
		t.Fatal(err)
	}
	// Baseline, shared proof only, shared proof + explicit equalities, then
	// reverse order: distinguish source scan savings from index predicate pruning.
	for pass, variant := range []int{0, 1, 2, 2, 1, 0} {
		fused := variant > 0
		tx, e := p.db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback()
		start := time.Now()
		trace := locationTrace(func(stage string, tx *sql.Tx, work func() error) error {
			metrics := rangeProfile(t, ctx, tx, work)
			metrics["pass"], metrics["variant"], metrics["stage"] = pass, variant, stage
			scaleLog(t, "FRESH_DELETE_STAGE", metrics)
			return nil
		})
		var route indexDeleteRoute
		if fused {
			if e = trace.run("verify_raw_events", tx, func() error { return verifyLocations(ctx, tx, "raw_events", "a", before) }); e != nil {
				t.Fatal(e)
			}
			route, e = p.x.verifyTypedRoute(ctx, tx, p.c, "a", before, trace)
			if e != nil {
				t.Fatal(e)
			}
			route.anchorEqualities = variant == 2
		} else {
			for _, table := range []string{"raw_events", "join_events"} {
				if e = trace.run("verify_"+table, tx, func() error { return verifyLocations(ctx, tx, table, "a", before) }); e != nil {
					t.Fatal(e)
				}
			}
			route, e = p.x.prepareDeleteRoute(ctx, tx, p.c, "a", before, trace)
			if e != nil {
				t.Fatal(e)
			}
		}
		{
			pred, args, e := locationPredicate("location", "a", before)
			if e != nil {
				t.Fatal(e)
			}
			for _, table := range []string{"raw_events", "join_events"} {
				if e = trace.run("delete_"+table, tx, func() error {
					_, err := tx.ExecContext(ctx, "DELETE FROM lake."+table+" WHERE tenant=$1 AND "+pred, args...)
					return err
				}); e != nil {
					t.Fatal(e)
				}
			}
		}
		if e != nil {
			t.Fatal(e)
		}
		if e = p.x.deleteLocated(ctx, tx, p.c, "a", 1, before, route, trace); e != nil {
			t.Fatal(e)
		}
		elapsed := time.Since(start)
		// Exact disappearance within the transaction, then exact old contents
		// restored by rollback; route/identity failure may never be committed.
		for _, table := range []string{"raw_events", "join_events", "event_elements"} {
			col := "location"
			if table == "event_elements" {
				col = "parent_location"
			}
			pred, args, e := locationPredicate(col, "a", before)
			if e != nil {
				t.Fatal(e)
			}
			var n int
			if e = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table+" WHERE tenant=$1 AND "+pred, args...).Scan(&n); e != nil || n != 0 {
				t.Fatal("incomplete delete", table, n, e)
			}
		}
		if e = tx.Rollback(); e != nil {
			t.Fatal(e)
		}
		scaleLog(t, "FRESH_DELETE_COMPARISON", map[string]any{"pass": pass, "variant": variant, "elapsed_us": elapsed.Microseconds(), "parents": len(before), "rolled_back": true})
	}
}

// Batch the independent integrity check, not the workload: point-checking
// thousands of IDs individually repeatedly scans identical Parquet files.
// Every changed ID and every element is checked, with duplicate detection.
func skewBatchIntegrity(t *testing.T, ctx context.Context, db *sql.DB, l *authority.Locator, changed map[int]*skewDocument, revision int64) {
	all := make([]int, 0, len(changed))
	for i := range changed {
		all = append(all, i)
	}
	slices.Sort(all)
	totalElements := 0
	for start := 0; start < len(all); start += 128 {
		ids := []string{}
		args := []any{}
		params := []string{}
		want := map[string]*skewDocument{}
		for _, i := range all[start:min(start+128, len(all))] {
			id := fmt.Sprintf("s%d", i)
			ids = append(ids, id)
			args = append(args, id)
			params = append(params, "?")
			want[id] = changed[i]
		}
		locations, e := l.Resolve(ctx, "events", "a", revision, ids)
		if e != nil {
			t.Fatal(e)
		}
		for id, d := range want {
			_, live := locations[id]
			if live != (d != nil) {
				t.Fatal("locator existence mismatch", id)
			}
		}
		where := " WHERE tenant='a' AND id IN (" + strings.Join(params, ",") + ")"
		for _, table := range []string{"raw_events", "join_events"} {
			projection := "data"
			if table == "join_events" {
				projection = "json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR"
			}
			rows, e := db.QueryContext(ctx, "SELECT id,location,"+projection+" FROM lake."+table+where, args...)
			if e != nil {
				t.Fatal(e)
			}
			seen := map[string]bool{}
			for rows.Next() {
				var id, body string
				var key int64
				if e = rows.Scan(&id, &key, &body); e != nil {
					t.Fatal(e)
				}
				if seen[id] || want[id] == nil || locations[id] != key {
					t.Fatal("duplicate/deleted/wrong location", table, id)
				}
				seen[id] = true
				var got skewDocument
				if e = json.Unmarshal([]byte(body), &got); e != nil || !reflect.DeepEqual(&got, want[id]) {
					t.Fatal("payload mismatch", table, id, e)
				}
			}
			if e = rows.Err(); e != nil {
				t.Fatal(e)
			}
			rows.Close()
			for id, d := range want {
				if d != nil && !seen[id] {
					t.Fatal("missing parent", table, id)
				}
			}
		}
		rows, e := db.QueryContext(ctx, "SELECT parent_id,element_ordinal,e0,e1,r0,r1,parent_location FROM lake.event_elements WHERE tenant='a' AND parent_id IN ("+strings.Join(params, ",")+") ORDER BY parent_id,element_ordinal", args...)
		if e != nil {
			t.Fatal(e)
		}
		seen := map[string]int{}
		for rows.Next() {
			var id, label, state, account, owner string
			var ordinal, key int64
			if e = rows.Scan(&id, &ordinal, &label, &state, &account, &owner, &key); e != nil {
				t.Fatal(e)
			}
			d := want[id]
			n := seen[id]
			if d == nil || n >= len(d.Items) || ordinal != int64(n+1) || label != d.Items[n].Label || state != d.Items[n].State || account != d.Account || owner != d.Owner || key != locations[id] {
				t.Fatal("element mismatch", id, ordinal)
			}
			seen[id]++
			totalElements++
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		rows.Close()
		for id, d := range want {
			if d != nil && seen[id] != len(d.Items) {
				t.Fatal("missing elements", id)
			}
		}
	}
	scaleLog(t, "INDEX_SKEW_INTEGRITY", map[string]any{"changed_ids": len(all), "elements": totalElements, "payloads_exact": true, "element_sets_exact": true, "batched": true})
}
