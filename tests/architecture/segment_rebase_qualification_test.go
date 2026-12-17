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

func segmentSeed() ([]segmentRecord, []string) {
	var seed []segmentRecord
	var target []string
	for i := 0; i < 80; i++ {
		id := fmt.Sprintf("opaque/provider.[%d]", i)
		body, _ := json.Marshal(skewBase(i))
		seed = append(seed, segmentRecord{id, body, false})
		if segmentFor(id) == 0 {
			target = append(target, id)
		}
	}
	return seed, target
}

func segmentExercise(t *testing.T, ctx context.Context, s segmentStore, reopen func() segmentStore, observe func(string)) {
	t.Helper()
	seed, target := segmentSeed()
	if len(target) < 4 {
		t.Fatal("insufficient target segment fixture")
	}
	if err := s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	segmentTargets(t, ctx, s)
	if observe != nil {
		observe("before")
	}
	want := map[string]string{}
	for _, r := range seed {
		want[r.ID] = string(r.Data)
	}
	initial := map[string]string{}
	for k, v := range want {
		initial[k] = v
	}
	queryChecks := 0
	check := func(store segmentStore, lease string, expected map[string]string) {
		t.Helper()
		got, err := store.view(ctx, lease)
		if err != nil || !reflect.DeepEqual(got, expected) {
			t.Fatal("view differs", lease, err, len(got), len(expected))
		}
		for v, want := range segmentQueryOracle(t, expected) {
			got, err := store.query(ctx, lease, skewPlan(v))
			if err != nil || got != want {
				t.Fatal("leased membership query differs", lease, v, got, want, err)
			}
			queryChecks++
		}
	}
	if err := s.pin(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	check(s, "old", initial)
	var untouched string
	if err := s.db.QueryRowContext(ctx, "SELECT count(*)::VARCHAR||':'||sum(hash(r))::VARCHAR FROM "+segmentRawRelation+" r WHERE segment<>0").Scan(&untouched); err != nil {
		t.Fatal(err)
	}
	// Four updates fill the hot allowance. The fifth must automatically rebase.
	for i := 0; i < 4; i++ {
		body := json.RawMessage(fmt.Sprintf(`{"account":"a0","owner":"u7","payload":"before-%d","items":[]}`, i))
		r := segmentRecord{target[i], body, false}
		if _, err := s.put(ctx, fmt.Sprintf("first-%d", i), r, ""); err != nil {
			t.Fatal(err)
		}
		want[r.ID] = string(body)
	}
	check(s, "old", initial) // Same generation, later hot head: still the old view.
	next := segmentRecord{target[0], json.RawMessage(`{"account":"a1","owner":"u8","items":[{"label":"active","state":"other"},{"label":"decoy","state":"ready"},{"label":"decoy","state":"ready"}],"unknown":{"kept":true}}`), false}
	var before int64
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM "+segmentRawRelation).Scan(&before); err != nil {
		t.Fatal(err)
	}
	for _, stop := range []string{"after_stage", "before_commit"} {
		if _, err := s.put(ctx, "switch", next, stop); !errors.Is(err, errLocatedCrash) {
			t.Fatal("rollback probe", stop, err)
		}
		var after, gen int64
		if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM "+segmentRawRelation).Scan(&after); err != nil || before != after {
			t.Fatal("staging leaked", err, before, after)
		}
		if err := s.db.QueryRowContext(ctx, "SELECT generation FROM lake.segment_manifest WHERE segment=0").Scan(&gen); err != nil || gen != 1 {
			t.Fatal("partial switch", err, gen)
		}
	}
	if _, err := s.put(ctx, "switch", next, "after_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	s = reopen()
	if rev, err := s.put(ctx, "switch", next, ""); err != nil || rev != 6 {
		t.Fatal("reopened retry", rev, err)
	}
	conflict := next
	conflict.Deleted = true
	if _, err := s.put(ctx, "switch", conflict, ""); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("conflicting retry", err)
	}
	want[next.ID] = string(next.Data)
	check(s, "old", initial)
	if err := s.pin(ctx, "new"); err != nil {
		t.Fatal(err)
	}
	check(s, "new", want)
	second := map[string]string{}
	for id, raw := range want {
		second[id] = raw
	}
	// Keep generations 1 and 2 leased, fill generation 3, then prove the
	// fourth generation is refused rather than dropping a reader's history.
	for i := 0; i < 7; i++ {
		r := segmentRecord{target[i%4], json.RawMessage(`{}`), true}
		if _, err := s.put(ctx, fmt.Sprintf("delete-%d", i), r, ""); err != nil {
			t.Fatal(err)
		}
		delete(want, r.ID)
	}
	if _, err := s.put(ctx, "pinned-cap", next, ""); err == nil {
		t.Fatal("retained generation cap bypassed")
	}
	check(s, "old", initial)
	if err := s.release(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.query(ctx, "old", skewPlan(1)); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("released view answered", err)
	}
	if _, err := s.put(ctx, "pinned-cap", next, ""); err != nil {
		t.Fatal("did not resume after release", err)
	}
	want[next.ID] = string(next.Data)
	check(s, "new", second)
	if err := s.release(ctx, "new"); err != nil {
		t.Fatal(err)
	}
	// More than ten whole rebase cycles with deletion, resurrection and empty
	// arrays. Owner-loop maintenance runs from put; no manual rebase trigger.
	for i := 0; i < 48; i++ {
		r := segmentRecord{target[i%len(target)], json.RawMessage(`{"account":"a0","owner":"u7","items":[]}`), false}
		if i%3 == 0 {
			r.Deleted = true
			r.Data = json.RawMessage(`{}`)
		}
		if i%3 == 1 {
			r.Data = next.Data
		}
		if _, err := s.put(ctx, fmt.Sprintf("cycle-%d", i), r, ""); err != nil {
			t.Fatal(err)
		}
		if r.Deleted {
			delete(want, r.ID)
		} else {
			want[r.ID] = string(r.Data)
		}
		if i%4 == 3 {
			if err := s.pin(ctx, "current"); err != nil {
				t.Fatal(err)
			}
			check(s, "current", want)
			if err := s.release(ctx, "current"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.pin(ctx, "final"); err != nil {
		t.Fatal(err)
	}
	check(reopen(), "final", want)
	var after string
	if err := s.db.QueryRowContext(ctx, "SELECT count(*)::VARCHAR||':'||sum(hash(r))::VARCHAR FROM "+segmentRawRelation+" r WHERE segment<>0").Scan(&after); err != nil || after != untouched {
		t.Fatal("unrelated segments rewritten logically", err)
	}
	var retained, raw, gen int64
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM lake.segment_generations WHERE segment=0").Scan(&retained); err != nil || retained > segmentGenerations {
		t.Fatal("retention bound", err, retained)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM "+segmentRawRelation+" WHERE segment=0").Scan(&raw); err != nil || raw > segmentGenerations*(segmentRows+segmentHotRows) {
		t.Fatal("raw bound", err, raw)
	}
	if err := s.db.QueryRowContext(ctx, "SELECT generation FROM lake.segment_manifest WHERE segment=0").Scan(&gen); err != nil || gen < 12 {
		t.Fatal("cycles missing", err, gen)
	}
	scaleLog(t, "SEGMENT_LIFECYCLE_RESULT", map[string]any{"generation": gen, "retained_generations": retained, "retained_raw_rows": raw, "seed_records": len(seed), "target_ids": len(target), "old_views_exact": true, "current_views_exact": true, "stage_rollback": true, "lost_ack_retry": true, "physical_gc": false, "capacity_gate": false})
	scaleLog(t, "SEGMENT_QUERY_RESULT", map[string]any{"exact_queries": queryChecks, "query_shapes": 5, "identity": "opaque_id", "immutable_targets": true, "target_mutations": false})
	if observe != nil {
		observe("after")
	}
}

func TestSegmentLifecycleLocal(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "ATTACH ':memory:' AS lake"); err != nil {
		t.Fatal(err)
	}
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x}
	segmentExercise(t, ctx, s, func() segmentStore { return s }, nil)
}

func TestSegmentLifecycleNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_REBASE") != "1" {
		t.Skip("explicit native segment lifecycle only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("segment_rebase_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	pg := postgres(t)
	trace := func(part int, m segmentState, tx *sql.Tx, work func() error) error {
		metric := rangeProfile(t, ctx, tx, work)
		// Shared hot files may contain other segments' rows, including retained
		// generations. This is no longer a segment-only physical input claim.
		bound := m.BaseRows + segmentCount*segmentGenerations*segmentHotRows
		if metric["files"].(int) > int(bound) {
			return fmt.Errorf("rebase exceeded physical input bound: %v", metric)
		}
		metric["segment"], metric["generation"], metric["input_row_bound"] = part, m.Generation, bound
		scaleLog(t, "SEGMENT_REBASE_INPUT", metric)
		return nil
	}
	var before map[string]bool
	observe := func(stage string) {
		rows, err := pg.QueryContext(ctx, `SELECT t.table_name,p.partition_value,f.data_file_id,f.path FROM `+scaleIdentifier(binding)+`.ducklake_data_file f JOIN `+scaleIdentifier(binding)+`.ducklake_table t ON f.table_id=t.table_id JOIN `+scaleIdentifier(binding)+`.ducklake_file_partition_value p ON p.table_id=f.table_id AND p.data_file_id=f.data_file_id WHERE t.table_name IN ('segment_raw','segment_members') AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL AND p.partition_key_index=1 AND p.partition_value<>'0'`)
		if err != nil {
			t.Fatal(err)
		}
		files := map[string]bool{}
		parts := map[string]bool{}
		for rows.Next() {
			var table, part, path string
			var id int64
			if err = rows.Scan(&table, &part, &id, &path); err != nil {
				t.Fatal(err)
			}
			parts[part] = true
			files[fmt.Sprintf("%s/%s/%d/%s", table, part, id, path)] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		if len(parts) != segmentCount-1 || len(files) == 0 {
			t.Fatal("missing native partition file proof", len(parts), len(files))
		}
		if stage == "before" {
			before = files
		} else if !reflect.DeepEqual(before, files) {
			t.Fatal("untouched physical files changed")
		} else {
			scaleLog(t, "SEGMENT_SHARED_FILES", map[string]any{"unchanged_segments": len(parts), "unchanged_files": len(files)})
		}
	}
	c, x := segmentDefinition(t)
	segmentExercise(t, ctx, segmentStore{db: db, tenant: "a", trace: trace, catalog: c, index: x}, func() segmentStore {
		return segmentStore{db: openLake(t, ctx, binding, false), tenant: "a", trace: trace, catalog: c, index: x}
	}, observe)
	sharedBinding := fmt.Sprintf("segment_rebase_%d", time.Now().UnixNano())
	shared := segmentStore{db: openLake(t, ctx, sharedBinding, true), tenant: "a", catalog: c, index: x}
	segmentSharedExercise(t, ctx, shared, func(batches int) {
		segmentPackedFiles(t, ctx, pg, sharedBinding, batches)
	}, func() {
		if err := shared.mergeHot(t, ctx, pg, sharedBinding); err != nil {
			t.Fatal(err)
		}
	})
	scaleLog(t, "SEGMENT_SHARED_HOT_COMPLETE", map[string]any{"binding": sharedBinding, "hot_head_survives_merge": true, "other_segment_versions_survive_retirement": true})
	scaleLog(t, "SEGMENT_REBASE_COMPLETE", map[string]any{"binding": binding, "physical_gc": false, "production_api": false, "paid_model_calls": 0})
}
