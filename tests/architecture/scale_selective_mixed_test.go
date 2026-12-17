package architecture

// Bounded mixed-load qualification, not production HTTP or a durability soak.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const mixedBatchSize = 64
const mixedPoolSize = 256
const mixedSeconds = 30

func TestMixedSelectiveOracle(t *testing.T) {
	mutations := map[int]string{}
	for batch, want := range [][4]int64{{18, 3, 2, 17}, {34, 3, 2, 33}, {50, 3, 2, 49}, {64, 1, 1, 64}} {
		changes, deltas := mixedChanges(batch + 1)
		if len(changes) != mixedBatchSize || len(deltas) != mixedBatchSize {
			t.Fatal("unexpected batch size")
		}
		for id, kind := range changes {
			mutations[id] = kind
		}
		for v := 0; v < 4; v++ {
			if got := selectiveOracle(mixedPoolSize, v, mutations); got != want[v] {
				t.Fatalf("batch %d variant %d: got %d want %d", batch+1, v, got, want[v])
			}
		}
	}
}

type selectiveDelta struct {
	ID      string          `json:"id"`
	Deleted bool            `json:"deleted"`
	Data    json.RawMessage `json:"data"`
}

func mixedChanges(batch int) (map[int]string, []selectiveDelta) {
	changes := map[int]string{}
	deltas := []selectiveDelta{}
	for j := 0; j < mixedBatchSize; j++ {
		id := ((batch-1)*mixedBatchSize + j) % mixedPoolSize
		kind := []string{"match", "empty", "deleted", "split"}[(batch/4+j)%4]
		changes[id] = kind
		items := []map[string]string{}
		if kind == "match" {
			// Larger fan-out than the base fixture; count parents, not elements.
			for k := 0; k < 32; k++ {
				items = append(items, map[string]string{"label": "item-42", "state": "ready"})
			}
		} else if kind == "split" {
			items = append(items, map[string]string{"label": "item-42", "state": "other"}, map[string]string{"label": "other-42", "state": "ready"})
		}
		data, _ := json.Marshal(map[string]any{"account": "a0", "owner": "u7", "payload": "mixed replacement", "items": items})
		deltas = append(deltas, selectiveDelta{fmt.Sprintf("s%d", id), kind == "deleted", data})
	}
	return changes, deltas
}

func mixedApply(ctx context.Context, tx *sql.Tx, c scaleCatalog, x elementIndex, ids []string, batched bool) error {
	// Staging contains the complete replacement, not a merge/partial update.
	for _, stmt := range []string{
		"DELETE FROM lake.raw_events WHERE tenant='a' AND id IN (SELECT id FROM mixed_delta)",
		"DELETE FROM lake.join_events WHERE tenant='a' AND id IN (SELECT id FROM mixed_delta)",
		"INSERT INTO lake.raw_events SELECT 'a',id,data FROM mixed_delta WHERE NOT deleted",
		`INSERT INTO lake.join_events SELECT 'a',id,doc.account,doc.owner,doc.payload,doc.items FROM (SELECT id,json_transform(data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc FROM mixed_delta WHERE NOT deleted)`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	if batched {
		return x.maintainBatch(ctx, tx, c, "a", ids)
	}
	for _, id := range ids {
		if err := x.maintain(ctx, tx, c, "a", id); err != nil {
			return err
		}
	}
	return nil
}

func mixedPublish(ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex, batch int, batched, commit bool) error {
	_, deltas := mixedChanges(batch)
	encoded, err := json.Marshal(deltas)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE mixed_delta AS SELECT value->>'id' AS id,(value->>'deleted')::BOOLEAN AS deleted,(value->'data')::VARCHAR AS data FROM json_each(?)`, string(encoded)); err != nil {
		return err
	}
	ids := []string{}
	for _, d := range deltas {
		ids = append(ids, d.ID)
	}
	if err := mixedApply(ctx, tx, c, x, ids, batched); err != nil {
		return err
	}
	if !commit {
		return nil
	}
	return tx.Commit()
}

func mixedReset(ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE mixed_delta AS SELECT id,false AS deleted,data FROM ("+selectiveFixture(0, mixedPoolSize)+")"); err != nil {
		return err
	}
	ids := []string{}
	for i := 0; i < mixedPoolSize; i++ {
		ids = append(ids, fmt.Sprintf("s%d", i))
	}
	if err := mixedApply(ctx, tx, c, x, ids, true); err != nil {
		return err
	}
	return tx.Commit()
}

func mixedIntegrity(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, x elementIndex) {
	t.Helper()
	// Neither a missing raw record nor a stale raw replacement is hidden by a
	// correct typed/index count. Compare the full changed raw/typed record sets.
	args := []any{}
	for i := 0; i < mixedPoolSize; i++ {
		args = append(args, fmt.Sprintf("s%d", i))
	}
	var sets [2]map[string]any
	for i, source := range []struct{ table, projection string }{
		{"raw_events", "SELECT id,data FROM changed"},
		{"join_events", "SELECT id,json_object('account',p_account,'owner',p_owner,'payload',p_payload,'items',p_items)::VARCHAR FROM changed"},
	} {
		sets[i] = map[string]any{}
		// Small explicit equality groups avoid the broad optional IN/mark-join
		// path for wide payload columns. A response limit alone is not a memory
		// bound. Check the entire hot set, in bounded groups, outside timed load.
		for start := 0; start < len(args); start += 4 {
			end := min(start+4, len(args))
			predicates := make([]string, end-start)
			for j := range predicates {
				predicates[j] = "id=?"
			}
			query := "WITH changed AS MATERIALIZED (SELECT * FROM lake." + source.table + " WHERE tenant='a' AND (" + strings.Join(predicates, " OR ") + ") LIMIT 5) " + source.projection
			rows, err := db.QueryContext(ctx, query, args[start:end]...)
			if err != nil {
				t.Fatal("integrity fetch", source.table, err)
			}
			for rows.Next() {
				var id, data string
				if err := rows.Scan(&id, &data); err != nil {
					rows.Close()
					t.Fatal("integrity scan", source.table, err)
				}
				if len(data) > 64<<10 || len(sets[i]) >= mixedPoolSize {
					rows.Close()
					t.Fatal("integrity response exceeds fixture budget")
				}
				if _, exists := sets[i][id]; exists {
					rows.Close()
					t.Fatal("duplicate record in integrity response", id)
				}
				var doc any
				if err := json.Unmarshal([]byte(data), &doc); err != nil {
					rows.Close()
					t.Fatal(err)
				}
				sets[i][id] = doc
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				t.Fatal("integrity rows", source.table, err)
			}
		}
	}
	if !reflect.DeepEqual(sets[0], sets[1]) {
		t.Fatal("raw/typed replacement or delete divergence")
	}
	// The duplicate-parent check must fail the whole publication, not double
	// index a record or advance the epoch. Intentionally malformed transaction
	// is rolled back and never made visible to readers.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	before, err := indexEpoch(ctx, tx, x.Source, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.join_events SELECT * FROM lake.join_events WHERE tenant='a' AND id='s255'"); err != nil {
		t.Fatal("duplicate fixture s255", err)
	}
	// s255 can be deleted by a mixed phase; use an unmodified, guaranteed row.
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.join_events SELECT * FROM lake.join_events WHERE tenant='a' AND id='s1000'"); err != nil {
		t.Fatal("duplicate fixture s1000", err)
	}
	if err := x.maintainBatch(ctx, tx, c, "a", []string{"s255", "s1000"}); err == nil || !strings.Contains(err.Error(), "duplicate parent ID") {
		t.Fatal("duplicate current parent not explicitly rejected", err)
	}
	after, err := indexEpoch(ctx, tx, x.Source, "a")
	if err != nil || before != after {
		t.Fatal("failed batch advanced coverage", before, after, err)
	}
}

type selectiveFileStats struct {
	ActiveDataFiles int64 `json:"active_data_files"`
	DataFiles       int64 `json:"all_registered_data_files"`
	DeleteFiles     int64 `json:"all_registered_delete_files"`
	Bytes           int64 `json:"all_registered_file_bytes"`
}

func mixedStorage(t *testing.T, ctx context.Context, binding, phase, point string) {
	t.Helper()
	rows, err := postgres(t).QueryContext(ctx, `SELECT t.table_name,
		count(*) FILTER (WHERE f.kind='data' AND f.end_snapshot IS NULL),
		count(*) FILTER (WHERE f.kind='data'),count(*) FILTER (WHERE f.kind='delete'),sum(f.file_size_bytes)
		FROM (SELECT table_id,end_snapshot,file_size_bytes,'data' AS kind FROM `+binding+`.ducklake_data_file
		UNION ALL SELECT table_id,end_snapshot,file_size_bytes,'delete' AS kind FROM `+binding+`.ducklake_delete_file) f
		JOIN `+binding+`.ducklake_table t ON t.table_id=f.table_id WHERE t.end_snapshot IS NULL GROUP BY t.table_name ORDER BY t.table_name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var table string
		var s selectiveFileStats
		if err := rows.Scan(&table, &s.ActiveDataFiles, &s.DataFiles, &s.DeleteFiles, &s.Bytes); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "SELECTIVE_MIXED_STORAGE", map[string]any{"phase": phase, "point": point, "table": table, "files": s})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func selectiveMixed(t *testing.T, ctx context.Context, writer *sql.DB, binding string, c scaleCatalog, x elementIndex, n int) {
	t.Helper()
	// Precompute independently from JSON, SQL and execution, outside timed load.
	expected := [mixedSeconds + 1][4]int64{}
	mutations := map[int]string{}
	for b := 0; b <= mixedSeconds; b++ {
		if b > 0 {
			changes, _ := mixedChanges(b)
			for id, kind := range changes {
				mutations[id] = kind
			}
		}
		for v := 0; v < 4; v++ {
			expected[b][v] = selectiveOracle(n, v, mutations)
		}
	}
	type phaseConfig struct {
		name              string
		batched, combined bool
	}
	phases := []phaseConfig{{"per_record", false, true}, {"batched", true, true}}
	routingComparison := os.Getenv("ARCHITECTURE_SELECTIVE_ROUTING") == "1"
	if routingComparison {
		// ABBA reduces fixed-order bias. All four use the SAME batched writer.
		phases = []phaseConfig{{"legacy_1", true, false}, {"combined_1", true, true}, {"combined_2", true, true}, {"legacy_2", true, false}}
	}
	for _, config := range phases {
		batched, phase := config.batched, config.name
		step := int64(mixedBatchSize)
		if batched {
			step = 1
		}
		if err := mixedReset(ctx, writer, c, x); err != nil {
			t.Fatal(err)
		}
		// Start each comparison with a rebuilt index so the second phase does
		// not inherit the first phase's active index fragmentation. Historical
		// catalog entries and parent files remain and are reported separately.
		if err := x.rebuild(ctx, writer, c, "a"); err != nil {
			t.Fatal(err)
		}
		// Roll back a complete 64-record replacement/delete/index publication.
		if err := mixedPublish(ctx, writer, c, x, 1, true, false); err != nil {
			t.Fatal(err)
		}
		var base int64
		if err := writer.QueryRowContext(ctx, "SELECT revision FROM lake.source_epochs WHERE source='events' AND tenant='a'").Scan(&base); err != nil {
			t.Fatal(err)
		}
		readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
		type queryTiming struct{ begin, compile, metadata, execute, end time.Duration }
		query := func(qctx context.Context, db *sql.DB, variant int) (batch int64, timing queryTiming, err error) {
			at := time.Now()
			tx, err := db.BeginTx(qctx, nil)
			timing.begin = time.Since(at)
			if err != nil {
				return 0, timing, err
			}
			defer func() {
				at := time.Now()
				e := tx.Rollback()
				timing.end = time.Since(at)
				if err == nil {
					err = e
				}
			}()
			r, err := x.routeSnapshot(qctx, tx, c, selectivePlan(variant), "a", config.combined)
			timing.compile, timing.metadata = r.CompileTime, r.MetadataTime
			if err != nil {
				return 0, timing, err
			}
			revision := r.Revision
			b := (revision - base) / step
			if revision < base || (revision-base)%step != 0 || b > mixedSeconds {
				return b, timing, fmt.Errorf("partial/unrecognized publication revision %d", revision)
			}
			var got int64
			at = time.Now()
			err = tx.QueryRowContext(qctx, r.SQL, r.Args...).Scan(&got)
			timing.execute = time.Since(at)
			if err == nil && (r.Name != "element_index" || got != expected[b][variant]) {
				err = fmt.Errorf("mixed oracle mismatch batch=%d variant=%d got=%d want=%d route=%s", b, variant, got, expected[b][variant], r.Name)
			}
			return b, timing, err
		}
		mixedIntegrity(t, ctx, writer, c, x)
		for _, r := range readers {
			for v := 0; v < 4; v++ {
				if _, _, err := query(ctx, r, v); err != nil {
					t.Fatal("warmup/rollback", err)
				}
			}
		}
		mixedStorage(t, ctx, binding, phase, "before")
		type request struct {
			at      time.Time
			variant int
		}
		type answer struct {
			elapsed     time.Duration
			batch       int64
			duringWrite bool
			err         error
			timing      queryTiming
			queueTime   time.Duration
		}
		queue := make(chan request, 8)
		results := make(chan answer, mixedSeconds*50)
		var wg sync.WaitGroup
		var writing atomic.Bool
		for _, reader := range readers {
			wg.Add(1)
			go func(reader *sql.DB) {
				defer wg.Done()
				for q := range queue {
					qctx, cancel := context.WithDeadline(ctx, q.at.Add(10*time.Second))
					queued := time.Since(q.at)
					during := writing.Load()
					b, timing, err := query(qctx, reader, q.variant)
					cancel()
					results <- answer{time.Since(q.at), b, during, err, timing, queued}
				}
			}(reader)
		}
		type writeResult struct {
			batches     int
			latencies   []time.Duration
			withinOffer int
			err         error
		}
		writes := make(chan writeResult, 1)
		start := time.Now()
		end := start.Add(mixedSeconds * time.Second)
		cpu := capacityCPU()
		go func() {
			result := writeResult{}
			defer func() { writes <- result }()
			for b := 1; b <= mixedSeconds; b++ {
				// Closed-loop writer: target one publication/sec, no hidden queue.
				due := start.Add(time.Duration(b-1) * time.Second)
				timer := time.NewTimer(max(0, time.Until(due)))
				select {
				case <-ctx.Done():
					timer.Stop()
					result.err = ctx.Err()
					return
				case <-timer.C:
				}
				if !time.Now().Before(end) {
					break
				}
				at := time.Now()
				writing.Store(true)
				wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
				err := mixedPublish(wctx, writer, c, x, b, batched, true)
				cancel()
				writing.Store(false)
				if err != nil {
					result.err = err
					return
				}
				result.batches++
				if time.Now().Before(end) {
					result.withinOffer++
				}
				result.latencies = append(result.latencies, time.Since(at))
			}
		}()
		// Fixed wall-clock arrivals: scheduler lag cannot silently lower the offer.
		rejected, late := 0, 0
		for i := 0; i < mixedSeconds*50; i++ {
			due := start.Add(time.Duration(i+1) * time.Second / 50)
			timer := time.NewTimer(max(0, time.Until(due)))
			select {
			case <-ctx.Done():
				timer.Stop()
				t.Fatal(ctx.Err())
			case <-timer.C:
			}
			if time.Since(due) > 20*time.Millisecond {
				rejected++
				late++
				continue
			}
			select {
			case queue <- request{due, i % 4}:
			default:
				rejected++
			}
		}
		close(queue)
		wg.Wait()
		readDrain := time.Since(start)
		close(results)
		wr := <-writes
		elapsed := time.Since(start)
		latencies := []time.Duration{}
		stageTimes := map[string][]time.Duration{}
		failures, overlapping := 0, 0
		seen := map[int64]bool{}
		for r := range results {
			latencies = append(latencies, r.elapsed)
			for name, d := range map[string]time.Duration{"queue": r.queueTime, "begin": r.timing.begin, "compile": r.timing.compile, "metadata": r.timing.metadata, "execute": r.timing.execute, "end": r.timing.end} {
				stageTimes[name] = append(stageTimes[name], d)
			}
			if r.err != nil {
				failures++
				t.Log(r.err)
			} else {
				seen[r.batch] = true
			}
			if r.duringWrite {
				overlapping++
			}
		}
		for name, times := range stageTimes {
			var sum time.Duration
			for _, d := range times {
				sum += d
			}
			mean := int64(0)
			if len(times) > 0 {
				mean = sum.Microseconds() / int64(len(times))
			}
			scaleLog(t, "SELECTIVE_ROUTE_TIMING", map[string]any{"phase": phase, "stage": name, "samples": len(times), "mean_us": mean, "p95_us": capacityPercentile(times, 95)})
		}
		scaleLog(t, "SELECTIVE_WRITE_TARGET", map[string]any{"phase": phase, "target": mixedSeconds, "committed_within_offer": wr.withinOffer, "committed_with_drain": wr.batches, "combined_metadata": config.combined})
		scaleLog(t, "SELECTIVE_MIXED_LOAD", map[string]any{"phase": phase, "source_records": n, "offered": mixedSeconds * 50, "offered_qps": 50, "offer_seconds": mixedSeconds, "completed": len(latencies), "rejected": rejected, "late_arrival_rejections": late, "failures": failures, "p95_us": capacityPercentile(latencies, 95), "read_drain_ms": readDrain.Milliseconds(), "total_ms": elapsed.Milliseconds(), "write_target_batches_per_second": 1, "write_batches": wr.batches, "write_records": wr.batches * mixedBatchSize, "write_p95_us": capacityPercentile(wr.latencies, 95), "cpu_usec": capacityCPU()["usage_usec"] - cpu["usage_usec"], "observed_revisions": len(seen), "queries_started_during_write": overlapping, "batch_records": mixedBatchSize})
		mixedStorage(t, ctx, binding, phase, "after")
		if wr.err != nil || failures > 0 || overlapping == 0 || len(seen) < 2 || wr.batches == 0 {
			t.Fatal("mixed gate", wr.err, failures, overlapping, len(seen), wr.batches)
		}
		if routingComparison && wr.withinOffer != mixedSeconds {
			t.Fatal("unequal achieved write rate invalidates routing comparison", wr.withinOffer)
		}
		for v := 0; v < 4; v++ {
			if b, _, err := query(ctx, readers[0], v); err != nil || b != int64(wr.batches) {
				t.Fatal("final revision", b, err)
			}
		}
		mixedIntegrity(t, ctx, writer, c, x)
		for _, r := range readers {
			r.Close()
		}
	}
	if err := mixedReset(ctx, writer, c, x); err != nil {
		t.Fatal(err)
	}
	scaleLog(t, "SELECTIVE_MIXED_COMPLETE", map[string]any{"restored_fixture": true, "rollback_batch": true, "raw_typed_record_sets": true, "duplicate_parent_rejected": true, "automatic_compaction": false, "production_api": false})
	if routingComparison {
		scaleLog(t, "SELECTIVE_ROUTING_COMPLETE", map[string]any{"phases": 4, "equal_write_target": true, "post_write_integrity": true})
	}
}
