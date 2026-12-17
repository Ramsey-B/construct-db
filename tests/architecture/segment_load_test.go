package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/authority"
)

func segmentLoadSeed(t *testing.T, ctx context.Context, s segmentStore, n int) {
	t.Helper()
	if err := s.init(ctx, nil); err != nil {
		t.Fatal(err)
	}
	runSQL(t, ctx, s.db, "CREATE TABLE lake.segment_epoch AS SELECT 'a' AS tenant,1::BIGINT AS revision")
	runSQL(t, ctx, s.db, `CREATE TABLE lake.segment_targets AS SELECT 'a' AS tenant,'t'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(100000) t(i)`)
	// Materialize only numeric fixture ordinals + routing, not a million raw
	// documents. Build one bounded partition at a time, avoiding thousands of
	// tiny seed files from scattering every 20k-row input page across all parts.
	runSQL(t, ctx, s.db, fmt.Sprintf(`CREATE TEMP TABLE segment_routes AS SELECT i,('0x'||substring(sha256('opaque/provider.['||i::VARCHAR||']'),1,2))::INTEGER%%%d AS segment FROM range(%d) t(i)`, s.partCount(), n))
	for part := 0; part < s.partCount(); part++ {
		runSQL(t, ctx, s.db, fmt.Sprintf(`CREATE OR REPLACE TEMP TABLE segment_seed AS SELECT id,%d AS segment,to_json(doc)::VARCHAR AS data,doc FROM (
 SELECT 'opaque/provider.['||i::VARCHAR||']' AS id,{'account':'a'||(i%%4)::VARCHAR,'owner':'u'||((i//4)%%25000)::VARCHAR,'payload':'skew',
 'items':CASE WHEN i%%10<8 THEN list_concat([{'label':'active','state':'ready'},{'label':'rare-'||(i%%10000)::VARCHAR,'state':'ready'}],CASE WHEN i%%3=0 THEN [{'label':'active','state':'ready'}] ELSE [] END) WHEN i%%10=8 THEN [{'label':'active','state':'other'},{'label':'decoy','state':'ready'}] WHEN i%%20=19 THEN [] ELSE NULL END} AS doc FROM segment_routes WHERE segment=%d)`, part, part))
		runSQL(t, ctx, s.db, `INSERT INTO lake.segment_raw SELECT 'a',segment,1,true,1,id,false,data,doc FROM segment_seed`)
		runSQL(t, ctx, s.db, `INSERT INTO lake.segment_members SELECT DISTINCT 'a',segment,1,1,id,u.item.label,u.item.state,doc.account,doc.owner,true,'1/'||segment::VARCHAR FROM segment_seed,UNNEST(doc.items) u(item)`)
	}
	runSQL(t, ctx, s.db, "DROP TABLE segment_seed")
	runSQL(t, ctx, s.db, "DROP TABLE segment_routes")
	runSQL(t, ctx, s.db, `UPDATE lake.segment_manifest SET base_rows=b.n FROM (SELECT segment,count(*) AS n FROM lake.segment_raw GROUP BY segment) b WHERE segment_manifest.segment=b.segment`)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	states, err := s.currentBundle(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, m := range states {
		total += m.BaseRows
	}
	if total != int64(n) {
		t.Fatal("seed cardinality", total, n)
	}
}

func TestSegmentBatchLocal(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	runSQL(t, ctx, db, "ATTACH ':memory:' AS lake")
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x, rowLimit: 131072, hotLimit: 256, guard: &segmentBarrier{}}
	segmentLoadSeed(t, ctx, s, 80)
	r := selectiveDelta{ID: "opaque/provider.[0]", Data: []byte(`{"account":"a0","owner":"u7","items":[]}`)}
	if _, err = s.publishBatch(ctx, "rollback", []selectiveDelta{r}, "before_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	if _, err = s.publishBatch(ctx, "write", []selectiveDelta{r}, "after_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	if rev, err := s.publishBatch(ctx, "write", []selectiveDelta{r}, ""); err != nil || rev != 2 {
		t.Fatal(rev, err)
	}
	if err = s.checkChanges(ctx, [][]selectiveDelta{{r}}); err != nil {
		t.Fatal(err)
	}
	r.Deleted = true
	if _, err = s.publishBatch(ctx, "write", []selectiveDelta{r}, ""); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("conflicting retry", err)
	}
	if _, err = s.publishBatch(ctx, "duplicate", []selectiveDelta{r, r}, ""); !errors.Is(err, authority.ErrInvalid) {
		t.Fatal("duplicate batch", err)
	}
	if _, err = s.reclaim(ctx, "not-private", ""); !errors.Is(err, authority.ErrInvalid) {
		t.Fatal("unsafe gc binding", err)
	}
	s.guard.binding = "segment_load_123"
	s.guard.RLock()
	result, err := s.reclaim(ctx, "segment_load_123", "")
	s.guard.RUnlock()
	if err != nil || result.Disposition != "reader_busy" {
		t.Fatal("reader guard", result, err)
	}
}

func TestSegmentLoadNative(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || os.Getenv("ARCHITECTURE_SEGMENT_LOAD") != "1" {
		t.Skip("explicit native segmented load only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("segment_load_%d", time.Now().UnixNano())
	db := openLake(t, ctx, binding, true)
	pg := postgres(t)
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x, rowLimit: 16384, hotLimit: 256, parts: 64, guard: &segmentBarrier{binding: binding}}
	control := os.Getenv("ARCHITECTURE_SEGMENT_UNPRUNED")
	if control != "" && control != "1" {
		t.Fatal("invalid pruning control")
	}
	s.unpruned = control == "1"
	costs := &segmentReadCosts{}
	segmentLoadSeed(t, ctx, s, 1000000)
	scaleLog(t, "SEGMENT_LOAD_FIXTURE", map[string]any{"binding": binding, "parents": 1000000, "segments": s.partCount(), "max_base_rows": s.rowLimit, "hot_limit": 256, "proactive_rebase_rows": 64, "identity": "opaque_string", "numeric_placement": false, "packed_seed": true, "generation_pruning": !s.unpruned})
	o := skewOracle{related: map[string]int{}}
	for i := 0; i < 1000000; i++ {
		o.apply(skewBase(i), 1)
	}
	wants := [][5]int64{{}, o.counts}
	batches := make([][]selectiveDelta, 120)
	for b := range batches {
		for j := 0; j < 64; j++ {
			i := skewFreshID(b, j)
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
			o.apply(d, 1)
			data := []byte("{}")
			if d != nil {
				data, _ = json.Marshal(d)
			}
			batches[b] = append(batches[b], selectiveDelta{ID: fmt.Sprintf("opaque/provider.[%d]", i), Data: data, Deleted: d == nil})
		}
		wants = append(wants, o.counts)
	}
	if err := s.pin(ctx, "old"); err != nil {
		t.Fatal(err)
	}
	readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
	batchID, reclaimed, rebases, stagedRebases := 0, 0, 0, 0
	s.trace = func(part int, m segmentState, tx *sql.Tx, work func() error) error {
		at := time.Now()
		err := work()
		if err == nil {
			stagedRebases++
		}
		scaleLog(t, "SEGMENT_LOAD_REBASE", map[string]any{"segment": part, "generation": m.Generation, "base_rows": m.BaseRows, "hot_rows": m.HotRows, "stage_ms": time.Since(at).Milliseconds()})
		return err
	}
	hooks := skewHooks{
		begin: s.begin,
		read:  func(ctx context.Context, tx *sql.Tx, v int) error { return s.currentQuery(ctx, tx, v, wants) },
		publish: func(ctx context.Context, b []selectiveDelta) error {
			batchID++
			_, err := s.publishBatch(ctx, fmt.Sprintf("load-%d", batchID), b, "")
			return err
		},
		maintenance: func() error {
			at := time.Now()
			if err := s.mergeHot(t, ctx, pg, binding); err != nil {
				return err
			}
			r, err := s.reclaim(ctx, binding, "")
			reclaimed += r.Files
			scaleLog(t, "SEGMENT_LOAD_GC", map[string]any{"result": r, "elapsed_ms": time.Since(at).Milliseconds()})
			return err
		},
	}
	passed := true
	for phase, rate := range []int{10, 10, 25, 25} {
		if phase == 3 {
			readers = append(readers, openLake(t, ctx, binding, false))
		}
		s.readTiming = costs.add
		if !skewLoad(t, ctx, locatedPublisher{db: db, c: c, x: x}, pg, binding, readers, wants, batches[phase*30:(phase+1)*30], phase, rate, hooks) {
			passed = false
		}
		s.readTiming = nil
		costs.report(t, phase)
		old := s
		old.db = readers[0]
		for v, want := range wants[1] {
			if got, err := old.query(ctx, "old", skewPlan(v)); err != nil || got != want {
				t.Fatal("old logical view", v, got, want, err)
			}
		}
		profileTx, done, err := s.begin(ctx, readers[0])
		if err != nil {
			t.Fatal(err)
		}
		// Count committed switches from the published manifest, not successful
		// staging calls: recovery probes can stage work and then roll it back.
		states, err := s.currentBundle(ctx, profileTx)
		if err != nil {
			done()
			t.Fatal(err)
		}
		rebases = 0
		for _, m := range states {
			rebases += int(m.Generation - 1)
		}
		scaleLog(t, "SEGMENT_LOAD_COMMITTED", map[string]any{"phase": phase, "rebases": rebases, "publications": batchID})
		for v := 0; v < 5; v++ {
			metric := rangeProfile(t, ctx, profileTx, func() error { return s.currentQuery(ctx, profileTx, v, wants) })
			metric["phase"], metric["variant"] = phase, v
			scaleLog(t, "SEGMENT_LOAD_QUERY_PROFILE", metric)
		}
		done()
		if !passed {
			scaleLog(t, "SEGMENT_LOAD_STOP", map[string]any{"failed_phase": phase, "reason": "do not raise offered load after failing a lower gate"})
			break
		}
	}
	if err := hooks.maintenance(); err != nil {
		t.Fatal(err)
	}
	if err := s.checkChanges(ctx, batches[:batchID]); err != nil {
		t.Fatal(err)
	}
	// Preserve final logical contents while exercising batch receipt recovery
	// on native transactions, including a newly opened engine after lost ack.
	if _, err := s.publishBatch(ctx, "recovery", batches[0], "before_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	if _, err := s.publishBatch(ctx, "recovery", batches[0], "after_commit"); !errors.Is(err, errLocatedCrash) {
		t.Fatal(err)
	}
	s.db = openLake(t, ctx, binding, false)
	if rev, err := s.publishBatch(ctx, "recovery", batches[0], ""); err != nil || rev != int64(batchID+2) {
		t.Fatal("native batch retry", rev, err)
	}
	if err := s.checkChanges(ctx, batches[:batchID]); err != nil {
		t.Fatal("post-recovery integrity", err)
	}
	scaleLog(t, "SEGMENT_LOAD_INTEGRITY", map[string]any{"changed_ids": batchID * 64, "raw_typed_memberships_exact": true, "native_batch_retry": true})
	if passed && (rebases == 0 || reclaimed == 0) {
		t.Fatal("missing integrated maintenance", rebases, reclaimed)
	}
	scaleLog(t, "SEGMENT_LOAD_COMPLETE", map[string]any{"binding": binding, "rebases": rebases, "staged_rebases_including_recovery": stagedRebases, "physically_deleted_files": reclaimed, "capacity_gate_passed": passed, "production_api": false, "paid_model_calls": 0})
	if !passed {
		t.Error("segmented concurrent capacity gate failed")
	}
}
