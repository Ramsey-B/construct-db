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
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func TestLocatedPredicate(t *testing.T) {
	if q, args, err := locationPredicate("location", "a", nil); err != nil || q != "false" || len(args) != 1 {
		t.Fatal(q, args, err)
	}
	for _, m := range []map[string]int64{{"a": 0}, {"a": 1, "b": 1}} {
		if _, _, err := locationPredicate("location", "a", m); err == nil {
			t.Fatal("invalid placement admitted")
		}
	}
	if _, _, err := locationPredicate("location OR true", "a", map[string]int64{"a": 1}); err == nil {
		t.Fatal("column injection")
	}
}

// Scatter eight sets of 64 parents across 50 base files, revisiting through
// replacement, empty arrays, delete and recreation. The IDs remain
// opaque to the publication code; only this independent fixture oracle knows n.
func locatedChanges(batch int) (map[int]string, []selectiveDelta) {
	_, items := mixedChanges(batch)
	mutations := map[int]string{}
	for j := range items {
		n := (j*15427 + ((batch-1)%8)*101) % 1000000
		items[j].ID = fmt.Sprintf("s%d", n)
		mutations[n] = []string{"match", "empty", "deleted", "split"}[(batch/4+j)%4]
	}
	return mutations, items
}

func TestScaleLocatorMixed(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SCALE_LOCATOR_MIXED") != "1" {
		t.Skip("native qualification only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("located_mixed_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	pg := postgres(t)
	c, x := selectiveCatalog(t)
	x.Placement = true
	if os.Getenv("ARCHITECTURE_INDEX_RANGES") == "1" {
		x.PlacementSpan = 62500
	}
	for _, q := range []string{
		"CREATE TABLE lake.source_epochs(source VARCHAR,tenant VARCHAR,revision BIGINT)",
		"INSERT INTO lake.source_epochs VALUES ('events','a',1)",
		"CREATE TABLE lake.index_coverage(index_id VARCHAR,tenant VARCHAR,revision BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.raw_events(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT)",
		"CREATE TABLE lake.join_events(tenant VARCHAR,id VARCHAR,p_account VARCHAR,p_owner VARCHAR,p_payload VARCHAR,p_items STRUCT(label VARCHAR,state VARCHAR)[],location BIGINT)",
		"CREATE TABLE lake.join_people AS SELECT 'a' AS tenant,'t'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100000) t(i)",
		"CREATE TABLE lake.location_head AS SELECT 1000001::BIGINT AS next_key",
		"CREATE TABLE lake.locator_pending(body VARCHAR)",
	} {
		runSQL(t, ctx, db, q)
	}
	for start := 0; start < 1000000; start += 20000 {
		runSQL(t, ctx, db, fmt.Sprintf("CREATE OR REPLACE TEMP TABLE ingest AS SELECT *,%d+row_number() OVER () AS location FROM (%s)", start, selectiveFixture(start, start+20000)))
		if start == 0 {
			c.Sources[0] = scaleInfer(t, ctx, db, "events", "join_events")
		}
		spec := scaleStructure(t, ctx, db)
		runSQL(t, ctx, db, "INSERT INTO lake.raw_events SELECT * FROM ingest")
		runSQL(t, ctx, db, "INSERT INTO lake.join_events SELECT tenant,id,doc.account,doc.owner,doc.payload,doc.items,location FROM (SELECT tenant,id,location,json_transform(data,"+quote(spec)+") AS doc FROM ingest)")
	}
	runSQL(t, ctx, db, "DROP TABLE ingest")
	if err := x.create(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	if err := x.rebuild(ctx, db, c, "a"); err != nil {
		t.Fatal(err)
	}
	ns := fmt.Sprintf("locator_mixed_%d", time.Now().UnixNano())
	l, err := authority.CreateLocator(ctx, pg, ns, binding+"/raw_events+join_events")
	if err != nil {
		t.Fatal(err)
	}
	backfill, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = l.Build(ctx, "events", "a", 1, 1000000, func(emit func([]authority.RecordLocation) error) error {
		rows, e := backfill.QueryContext(ctx, "SELECT id,location FROM lake.raw_events WHERE tenant='a'")
		if e != nil {
			return e
		}
		defer rows.Close()
		page := []authority.RecordLocation{}
		for rows.Next() {
			var item authority.RecordLocation
			if e = rows.Scan(&item.ID, &item.Key); e != nil {
				return e
			}
			page = append(page, item)
			if len(page) == 1024 {
				if e = emit(page); e != nil {
					return e
				}
				page = page[:0]
			}
		}
		if e = rows.Err(); e != nil {
			return e
		}
		if len(page) > 0 {
			return emit(page)
		}
		return nil
	})
	backfill.Rollback()
	if err != nil {
		t.Fatal(err)
	}
	p := locatedPublisher{db: db, locator: l, c: c, x: x}
	selectiveDeleteRouting(t, ctx, db, c, x)
	p.trace = func(label string, tx *sql.Tx, work func() error) error {
		if tx == nil {
			return work()
		} // host-side/commit timing has no active SQL transaction
		path := "/tmp/located-" + label + ".json"
		if _, e := tx.ExecContext(ctx, "SET enable_profiling='json'"); e != nil {
			return e
		}
		if _, e := tx.ExecContext(ctx, "SET profiling_output="+quote(path)); e != nil {
			return e
		}
		e := work()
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
		var profile map[string]any
		if e = json.Unmarshal(body, &profile); e != nil {
			return e
		}
		files, found := locatorFiles(profile)
		scaleLog(t, "LOCATED_PUBLICATION_SCAN", map[string]any{"stage": label, "files": files, "file_metric_found": found, "bytes_read": profile["total_bytes_read"], "profile": profile})
		if strings.HasPrefix(label, "verify_") && (!found || files > 64) {
			return fmt.Errorf("unbounded source placement scan: %s files=%d", label, files)
		}
		return nil
	}
	scaleLog(t, "LOCATED_MIXED_FIXTURE", map[string]any{"binding": binding, "records": 1000000, "target_records": 100000, "locator_namespace": ns})
	const batches = 32
	oracles := map[int64][4]int64{}
	mutations := map[int]string{}
	for batch := 0; batch <= batches; batch++ {
		if batch > 0 {
			changes, _ := locatedChanges(batch)
			for id, kind := range changes {
				mutations[id] = kind
			}
		}
		var expected [4]int64
		for v := range expected {
			expected[v] = selectiveOracle(1000000, v, mutations)
		}
		oracles[int64(batch+1)] = expected
	}
	// Every read obtains the oracle revision from the SAME transaction as its
	// query. No revision read on another connection, no assumed "latest" oracle.
	reader := openLake(t, ctx, binding, false)
	read := func(v int) error {
		tx, e := reader.BeginTx(ctx, nil)
		if e != nil {
			return e
		}
		defer tx.Rollback()
		r, e := x.routeSnapshot(ctx, tx, c, selectivePlan(v), "a", false)
		if e != nil {
			return e
		}
		if r.Name != "element_index" {
			return fmt.Errorf("unexpected route %s", r.Name)
		}
		var count int64
		if e = tx.QueryRowContext(ctx, r.SQL, r.Args...).Scan(&count); e != nil {
			return e
		}
		expected, ok := oracles[r.Revision]
		if !ok || count != expected[v] {
			return fmt.Errorf("revision %d variant %d: got %d want %d", r.Revision, v, count, expected[v])
		}
		return tx.Commit()
	}
	for v := 0; v < 4; v++ {
		if err = read(v); err != nil {
			t.Fatal(err)
		}
	}
	// Lost process before the locator commit; new reads of the element index
	// remain correct, but a point lookup at the new revision must fail closed.
	_, delta := locatedChanges(1)
	if err = p.publish(ctx, delta, true); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	if _, err = l.Resolve(ctx, "events", "a", 2, []string{delta[0].ID}); !errors.Is(err, authority.ErrLocatorUnavailable) {
		t.Fatal("publication gap admitted", err)
	}
	for v := 0; v < 4; v++ {
		if err = read(v); err != nil {
			t.Fatal(err)
		}
	}
	// Reopen with only durable state; automatic reconciliation runs as the
	// normal next write begins, not an operator-triggered repair.
	p = locatedPublisher{db: db, locator: l, c: c, x: x}
	_, delta = locatedChanges(2)
	if err = p.publish(ctx, delta, false); err != nil {
		t.Fatal("automatic recovery", err)
	}
	// Already-committed locator plus uncleared journal (lost ack) must also be
	// reconciled on the next write rather than replaying record replacements.
	_, delta = locatedChanges(3)
	if err = p.publish(ctx, delta, true); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	var journalBody string
	if err = db.QueryRowContext(ctx, "SELECT body FROM lake.locator_pending").Scan(&journalBody); err != nil {
		t.Fatal(err)
	}
	var journal locatedJournal
	if err = json.Unmarshal([]byte(journalBody), &journal); err != nil {
		t.Fatal(err)
	}
	if err = l.Advance(ctx, "events", "a", journal.Previous, journal.Revision, journal.Locations); err != nil {
		t.Fatal(err)
	}
	_, delta = locatedChanges(4)
	if err = p.publish(ctx, delta, false); err != nil {
		t.Fatal("ack recovery", err)
	}
	var wg sync.WaitGroup
	stop := make(chan struct{})
	fail := make(chan error, 1)
	reads := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if e := read(reads % 4); e != nil {
				fail <- e
				return
			}
			reads++
		}
	}()
	writeTimes := []int64{}
	phaseStart := time.Now()
	for batch := 5; batch <= batches; batch++ {
		timer := time.NewTimer(max(0, time.Until(phaseStart.Add(time.Duration(batch-5)*time.Second))))
		select {
		case <-ctx.Done():
			timer.Stop()
			err = ctx.Err()
		case <-timer.C:
		}
		if err != nil {
			break
		}
		_, delta = locatedChanges(batch)
		start := time.Now()
		err = p.publish(ctx, delta, false)
		writeTimes = append(writeTimes, time.Since(start).Microseconds())
		if err != nil {
			break
		}
	}
	close(stop)
	wg.Wait()
	if err != nil {
		t.Fatal("located publication", err)
	}
	select {
	case e := <-fail:
		t.Fatal(e)
	default:
	}
	if reads < 4 {
		t.Fatal("insufficient overlapping reads", reads)
	}
	for v := 0; v < 4; v++ {
		if err = read(v); err != nil {
			t.Fatal(err)
		}
		got, _, e := selectiveQuery(ctx, reader, c, x, selectivePlan(v), false)
		if e != nil || got != oracles[batches+1][v] {
			t.Fatal("final typed oracle", v, got, e)
		}
	}
	locatedIntegrity(t, ctx, db, l, batches)
	var pending int
	if err = db.QueryRowContext(ctx, "SELECT count(*) FROM lake.locator_pending").Scan(&pending); err != nil || pending != 0 {
		t.Fatal("pending publication left", err, pending)
	}
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "LOCATED_MIXED_COMPLETE", map[string]any{"batches": batches, "changes": batches * 64, "overlapping_exact_reads": reads, "write_us": writeTimes, "phase_ms": time.Since(phaseStart).Milliseconds(), "lost_process_recovered": true, "lost_ack_recovered": true, "peak_cgroup_bytes": string(peak), "production_api": false, "fixed_rate_capacity_gate": false})
}

func locatedIntegrity(t *testing.T, ctx context.Context, db *sql.DB, l *authority.Locator, batches int) {
	t.Helper()
	expected := map[string]selectiveDelta{}
	for b := 1; b <= batches; b++ {
		_, items := locatedChanges(b)
		for _, item := range items {
			expected[item.ID] = item
		}
	}
	ids := []string{}
	args := []any{"a"}
	params := []string{}
	for id := range expected {
		ids = append(ids, id)
		args = append(args, id)
		params = append(params, fmt.Sprintf("$%d", len(args)))
	}
	locations, err := l.Resolve(ctx, "events", "a", int64(batches+1), ids)
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"raw_events", "join_events"} {
		rows, e := db.QueryContext(ctx, "SELECT id,location FROM lake."+table+" WHERE tenant=$1 AND id IN ("+strings.Join(params, ",")+")", args...)
		if e != nil {
			t.Fatal(e)
		}
		seen := map[string]bool{}
		for rows.Next() {
			var id string
			var key int64
			if e = rows.Scan(&id, &key); e != nil {
				t.Fatal(e)
			}
			if expected[id].Deleted || locations[id] != key || seen[id] {
				t.Fatal("stale/duplicate source version", table, id, key)
			}
			seen[id] = true
		}
		e = rows.Err()
		rows.Close()
		if e != nil || len(seen) != len(locations) {
			t.Fatal("source/locator identity set", table, e, len(seen), len(locations))
		}
		live := []string{}
		for id := range locations {
			live = append(live, id)
		}
		for start := 0; start < len(live); start += 8 {
			group := map[string]int64{}
			for _, id := range live[start:min(start+8, len(live))] {
				group[id] = locations[id]
			}
			pred, values, e := locationPredicate("location", "a", group)
			if e != nil {
				t.Fatal(e)
			}
			projection := "data"
			if table == "join_events" {
				projection = "json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR"
			}
			rows, e = db.QueryContext(ctx, "SELECT id,"+projection+" FROM lake."+table+" WHERE tenant=$1 AND "+pred, values...)
			if e != nil {
				t.Fatal(e)
			}
			for rows.Next() {
				var id, data string
				if e = rows.Scan(&id, &data); e != nil {
					t.Fatal(e)
				}
				var got, want any
				if e = json.Unmarshal([]byte(data), &got); e != nil {
					t.Fatal(e)
				}
				if e = json.Unmarshal(expected[id].Data, &want); e != nil {
					t.Fatal(e)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatal("full replacement mismatch", table, id)
				}
			}
			e = rows.Err()
			rows.Close()
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	want := map[string]string{}
	for id, item := range expected {
		if item.Deleted {
			continue
		}
		var doc struct {
			Account, Owner string
			Items          []struct{ Label, State string }
		}
		if err = json.Unmarshal(item.Data, &doc); err != nil {
			t.Fatal(err)
		}
		for j, element := range doc.Items {
			want[fmt.Sprintf("%s/%d", id, j+1)] = fmt.Sprintf("%s/%s/%s/%s/%s/%d", indexBucket(element.Label), doc.Account, doc.Owner, element.Label, element.State, locations[id])
		}
	}
	rows, err := db.QueryContext(ctx, "SELECT parent_id,element_ordinal,bucket,r0,r1,e0,e1,parent_location FROM lake.event_elements WHERE tenant=$1 AND parent_id IN ("+strings.Join(params, ",")+")", args...)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for rows.Next() {
		var id, bucket, account, owner, label, state string
		var ordinal, key int64
		if err = rows.Scan(&id, &ordinal, &bucket, &account, &owner, &label, &state, &key); err != nil {
			t.Fatal(err)
		}
		identity := fmt.Sprintf("%s/%d", id, ordinal)
		if _, ok := got[identity]; ok {
			t.Fatal("duplicate indexed ordinal", identity)
		}
		got[identity] = fmt.Sprintf("%s/%s/%s/%s/%s/%d", bucket, account, owner, label, state, key)
	}
	err = rows.Err()
	rows.Close()
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("full element set mismatch", err, len(got), len(want))
	}
	scaleLog(t, "LOCATED_INTEGRITY", map[string]any{"changed_ids": len(expected), "live_records": len(locations), "elements": len(got), "raw_typed_payloads_exact": true, "element_set_exact": true})
}
