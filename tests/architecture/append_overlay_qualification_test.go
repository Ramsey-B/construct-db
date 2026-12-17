package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func appendMerge(t *testing.T, ctx context.Context, db, pg *sql.DB, binding string) error {
	for _, table := range []string{"append_raw", "append_typed", "append_elements", "append_memberships", "append_batches"} {
		if _, err := db.ExecContext(ctx, "CALL lake.set_option('target_file_size','4MB',table_name=>"+quote(table)+")"); err != nil {
			return err
		}
		var files, bytes int64
		err := pg.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(file_size_bytes),0) FROM (SELECT f.file_size_bytes FROM `+scaleIdentifier(binding)+`.ducklake_data_file f JOIN `+scaleIdentifier(binding)+`.ducklake_table t ON t.table_id=f.table_id WHERE t.table_name=$1 AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL AND f.file_size_bytes<1000000 LIMIT 513) q`, table).Scan(&files, &bytes)
		if err != nil {
			return err
		}
		if files > 512 || bytes > 32<<20 {
			return fmt.Errorf("hot merge input limit: files=%d bytes=%d", files, bytes)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		var schema, name string
		var processed, created int64
		at := time.Now()
		err = tx.QueryRowContext(ctx, "CALL ducklake_merge_adjacent_files('lake',"+quote(table)+",max_compacted_files=>1,max_file_size=>1000000)").Scan(&schema, &name, &processed, &created)
		if err == sql.ErrNoRows {
			tx.Rollback()
			continue
		}
		if err != nil || schema != "main" || name != table || processed < 2 || processed > files || created != 1 {
			tx.Rollback()
			return fmt.Errorf("hot merge: %s %v", table, err)
		}
		if err = tx.Commit(); err != nil {
			return err
		}
		scaleLog(t, "APPEND_HOT_MERGE", map[string]any{"table": table, "input_files": files, "input_bytes": bytes, "processed": processed, "created": created, "elapsed_ms": time.Since(at).Milliseconds()})
	}
	return nil
}

func appendBaseDigest(t *testing.T, ctx context.Context, db *sql.DB) [4]string {
	var out [4]string
	for i, table := range []string{"raw_events", "join_events", "event_elements", "base_memberships"} {
		if err := db.QueryRowContext(ctx, "SELECT count(*)::VARCHAR||':'||sum(hash(r))::VARCHAR FROM lake."+table+" r").Scan(&out[i]); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func testAppendOverlay(t *testing.T, ctx context.Context, db, pg *sql.DB, binding, locatorNamespace string, c scaleCatalog, x elementIndex, baseKeys *authority.Locator) {
	p := appendPublisher{db, c, x, binding, baseKeys}
	buildStart := time.Now()
	if err := p.create(ctx); err != nil {
		t.Fatal(err)
	}
	scaleLog(t, "MEMBERSHIP_BUILD", map[string]any{"elapsed_ms": time.Since(buildStart).Milliseconds()})
	for _, table := range []string{"event_elements", "base_memberships"} {
		var count, files, bytes int64
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM lake."+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if err := pg.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(f.file_size_bytes),0) FROM `+scaleIdentifier(binding)+`.ducklake_data_file f JOIN `+scaleIdentifier(binding)+`.ducklake_table t ON t.table_id=f.table_id WHERE t.table_name=$1 AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL`, table).Scan(&files, &bytes); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "MEMBERSHIP_STORAGE", map[string]any{"table": table, "rows": count, "files": files, "bytes": bytes})
	}
	baseDigest := appendBaseDigest(t, ctx, db)
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	wants := [][5]int64{{}, o.counts}
	changed := map[string]*skewDocument{}
	batches := make([][]selectiveDelta, 120)
	for b := range batches {
		for j := 0; j < 64; j++ {
			i := skewFreshID(b, j)
			id := fmt.Sprintf("s%d", i)
			if _, ok := changed[id]; ok {
				t.Fatal("repeated fresh ID")
			}
			o.apply(skewBase(i), -1)
			var d *skewDocument
			switch (b/4 + j) % 4 {
			case 0:
				d = &skewDocument{"a0", "u7", "replacement", []skewItem{{"active", "ready"}, {"rare-42", "ready"}, {"active", "ready"}}}
			case 1:
				d = &skewDocument{"a0", "u7", "empty", []skewItem{}}
			case 3:
				d = &skewDocument{"a1", "u8", "split", []skewItem{{"active", "other"}, {"decoy", "ready"}}}
			}
			changed[id] = d
			o.apply(d, 1)
			data := []byte("{}")
			if d != nil {
				data, _ = json.Marshal(d)
			}
			batches[b] = append(batches[b], selectiveDelta{ID: id, Data: data, Deleted: d == nil})
		}
		wants = append(wants, o.counts)
	}
	scaleLog(t, "APPEND_OVERLAY_FIXTURE", map[string]any{"binding": binding, "locator_namespace": locatorNamespace, "shadow_keys": "numeric", "parents": 1000000, "fresh_ids": len(changed), "version_limit": appendVersionLimit, "byte_limit": appendByteLimit, "element_limit": appendElementLimit, "production_api": false})
	oldDB := openLake(t, ctx, binding, false)
	old, err := oldDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Rollback()
	if err = p.read(ctx, old, 1, wants, false); err != nil {
		t.Fatal(err)
	}
	readers := []*sql.DB{}
	warm := func(r *sql.DB) {
		tx, e := r.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer tx.Rollback()
		for v := 0; v < 5; v++ {
			if e = p.read(ctx, tx, v, wants, false); e != nil {
				t.Fatal(e)
			}
		}
	}
	for i := 0; i < 2; i++ {
		r := openLake(t, ctx, binding, false)
		warm(r)
		readers = append(readers, r)
	}
	batchID := 0
	hooks := skewHooks{
		publish: func(ctx context.Context, d []selectiveDelta) error {
			batchID++
			_, e := p.publish(ctx, fmt.Sprintf("load-%d", batchID), d, "")
			return e
		},
		read:        func(ctx context.Context, tx *sql.Tx, v int) error { return p.read(ctx, tx, v, wants, false) },
		maintenance: func() error { return appendMerge(t, ctx, db, pg, binding) },
	}
	passed := true
	for phase, rate := range []int{10, 10, 25, 25} {
		if phase == 3 {
			r := openLake(t, ctx, binding, false)
			warm(r)
			readers = append(readers, r)
		}
		if !skewLoad(t, ctx, locatedPublisher{db: db, c: c, x: x}, pg, binding, readers, wants, batches[phase*30:(phase+1)*30], phase, rate, hooks) {
			passed = false
		}
		// Isolated profiles are outside the capacity window and cannot turn
		// queued/rejected requests into successes. Same pinned snapshot per pass.
		profileTx, profileErr := readers[0].BeginTx(ctx, nil)
		if profileErr != nil {
			t.Fatal(profileErr)
		}
		for v := 0; v < 5; v++ {
			for pass := 0; pass < 2; pass++ {
				membership := (phase+pass)%2 == 0
				var parts map[string]any
				metric := rangeProfile(t, ctx, profileTx, func() error {
					var e error
					if membership {
						parts, e = p.readMeasured(ctx, profileTx, v, wants, false)
					} else {
						parts, e = p.readMeasured(ctx, profileTx, v, wants, false, false)
					}
					return e
				})
				for key, value := range parts {
					metric[key] = value
				}
				metric["phase"], metric["variant"] = phase, v
				metric["membership"], metric["pass"] = membership, pass
				scaleLog(t, "APPEND_READ_PROFILE", metric)
			}
		}
		profileTx.Rollback()
		// Cross-check the index overlay against the complete typed current-state
		// relation, outside offered-load timing, on every phase boundary.
		tx, e := db.BeginTx(ctx, nil)
		if e != nil {
			t.Fatal(e)
		}
		for v := 0; v < 5; v++ {
			if e = p.read(ctx, tx, v, wants, true); e != nil {
				t.Fatal(e)
			}
		}
		if e = p.checkMembership(ctx, tx); e != nil {
			t.Fatal(e)
		}
		tx.Rollback()
		if e = p.read(ctx, old, 1, wants, false); e != nil {
			t.Fatal("old overlay snapshot", e)
		}
	}
	for _, r := range readers {
		r.Close()
	}
	// Exercise real DuckLake rollback/lost-ack boundaries after the timed load.
	// Reapply identical contents: one extra committed version per first-batch
	// record, but no logical answer changes. Retry must not add a third copy.
	if _, e := p.publish(ctx, "recovery-probe", batches[0], "before_commit"); !errors.Is(e, errLocatedCrash) {
		t.Fatal("native rollback probe", e)
	}
	tx, e := db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	if e = p.read(ctx, tx, 1, wants, false); e != nil {
		t.Fatal("rollback visibility", e)
	}
	tx.Rollback()
	if _, e = p.publish(ctx, "recovery-probe", batches[0], "after_commit"); !errors.Is(e, errLocatedCrash) {
		t.Fatal("native lost-ack probe", e)
	}
	wants = append(wants, wants[len(wants)-1])
	reopened := openLake(t, ctx, binding, false)
	reopenedKeys, e := authority.OpenLocator(ctx, pg, locatorNamespace, binding+"/raw_events+join_events")
	if e != nil {
		t.Fatal(e)
	}
	p = appendPublisher{reopened, c, x, binding, reopenedKeys}
	if revision, e := p.publish(ctx, "recovery-probe", batches[0], ""); e != nil || revision != 122 {
		t.Fatal("native receipt replay", revision, e)
	}
	if _, e = p.publish(ctx, "recovery-probe", batches[1], ""); !errors.Is(e, authority.ErrInvariant) {
		t.Fatal("native receipt conflict", e)
	}
	if e = p.read(ctx, old, 1, wants, false); e != nil {
		t.Fatal("old snapshot after recovery", e)
	}
	tx, e = reopened.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	for v := 0; v < 5; v++ {
		for _, typed := range []bool{false, true} {
			if e = p.read(ctx, tx, v, wants, typed); e != nil {
				t.Fatal(e)
			}
		}
	}
	tx.Rollback()
	if got := appendBaseDigest(t, ctx, db); got != baseDigest {
		t.Fatal("base tables changed", got, baseDigest)
	}
	appendIntegrity(t, ctx, p, changed)
	old.Rollback()
	oldDB.Close()
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "APPEND_OVERLAY_COMPLETE", map[string]any{"capacity_gate_passed": passed, "changes": 7680, "recovery_probe_versions": 64, "native_retry_idempotent": true, "base_unchanged": true, "snapshot_exact": true, "peak_cgroup_bytes": string(peak), "production_api": false, "paid_model_calls": 0})
	if !passed {
		t.Error("append overlay capacity gate failed; exactness checks completed")
	}
}

func appendIntegrity(t *testing.T, ctx context.Context, p appendPublisher, want map[string]*skewDocument) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = p.checkMembership(ctx, tx); err != nil {
		t.Fatal(err)
	}
	m, err := p.manifest(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	keys := map[string]int64{}
	for _, typed := range []bool{false, true} {
		projection := "d.data"
		table := "current_raw"
		if typed {
			table = "current_events"
			projection = "json_object('account',d.p_account,'owner',d.p_owner,'payload',d.p_payload,'items',d.p_items)::VARCHAR"
		}
		rows, e := tx.QueryContext(ctx, appendRelations(m)+"SELECT d.id,d.location,"+projection+",h.location,h.deleted FROM "+table+" d JOIN append_heads h ON d.tenant=h.tenant AND d.id=h.id WHERE d.tenant=$1", "a")
		if e != nil {
			t.Fatal(e)
		}
		seen := map[string]bool{}
		for rows.Next() {
			var id, body string
			var key, expectedKey int64
			var deleted bool
			if e = rows.Scan(&id, &key, &body, &expectedKey, &deleted); e != nil {
				t.Fatal(e)
			}
			if seen[id] || want[id] == nil || key <= 0 || key != expectedKey || deleted {
				t.Fatal("unexpected live overlay record", id)
			}
			seen[id] = true
			if typed && keys[id] != key {
				t.Fatal("typed key mismatch", id)
			}
			keys[id] = key
			var got skewDocument
			if e = json.Unmarshal([]byte(body), &got); e != nil || !reflect.DeepEqual(&got, want[id]) {
				t.Fatal("overlay payload mismatch", id, e)
			}
		}
		if e = rows.Err(); e != nil {
			t.Fatal(e)
		}
		rows.Close()
		for id, d := range want {
			if (d != nil) != seen[id] {
				t.Fatal("overlay presence mismatch", id)
			}
		}
	}
	rows, err := tx.QueryContext(ctx, appendRelations(m)+"SELECT d.parent_id,d.element_ordinal,d.e0,d.e1,d.r0,d.r1,d.parent_location FROM current_elements d SEMI JOIN append_heads h ON d.tenant=h.tenant AND d.parent_id=h.id WHERE d.tenant=$1 ORDER BY d.parent_id,d.element_ordinal", "a")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	elements := 0
	for rows.Next() {
		var id, label, state, account, owner string
		var ordinal, key int64
		if err = rows.Scan(&id, &ordinal, &label, &state, &account, &owner, &key); err != nil {
			t.Fatal(err)
		}
		d := want[id]
		n := seen[id]
		if d == nil || n >= len(d.Items) || ordinal != int64(n+1) || label != d.Items[n].Label || state != d.Items[n].State || account != d.Account || owner != d.Owner || key != keys[id] {
			t.Fatal("overlay element mismatch", id)
		}
		seen[id]++
		elements++
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	for id, d := range want {
		if d != nil && seen[id] != len(d.Items) {
			t.Fatal("overlay missing elements", id)
		}
	}
	var versions int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM lake.append_raw WHERE tenant='a'").Scan(&versions); err != nil || versions != m.Versions {
		t.Fatal("overlay version accounting", versions, m, err)
	}
	scaleLog(t, "APPEND_OVERLAY_INTEGRITY", map[string]any{"changed_ids": len(want), "live_ids": len(keys), "elements": elements, "versions": versions, "accounted_bytes": m.Bytes, "payloads_exact": true, "element_sets_exact": true})
}
