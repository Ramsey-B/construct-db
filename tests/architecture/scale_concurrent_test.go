package architecture

// Opt-in mechanism experiment: independent engines in ONE process. This does
// not qualify HTTP admission, process isolation, arbitrary JSON drift or 50 TB.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

func cardinalFixture(from, to int, target bool) string {
	f := scaleFamilies[1]
	s := scaleFixtureSQL(f, from, to, "a", target)
	if target {
		s = strings.ReplaceAll(s, "i%97", "i//4")
		s = strings.Split(s, " WHERE NOT ")[0]
	} else {
		s = strings.ReplaceAll(s, "i%97", "(i//4)%75000")
	}
	return s
}

// Independent reference set: target identities repeat across four accounts;
// removing the account key therefore overcounts the scoped relationship query.
func cardinalOracle(n, mutation, variant int) int64 {
	count := int64(0)
	keys := map[int]bool{}
	for i := 0; i < n; i++ {
		if mutation >= 2 && i >= 1000 && i < 2000 {
			continue
		}
		good := i%6 < 2
		if variant == 3 {
			good = i%6 < 3
		}
		if mutation >= 1 && i < 1000 {
			good = false
		}
		if !good || (variant == 2 && i%4 != 0) {
			continue
		}
		count++
		keys[i%300000] = true
	}
	if variant == 1 || variant == 2 {
		return int64(len(keys))
	}
	return count
}

func TestScaleConcurrent(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SCALE_CONCURRENT") != "1" {
		t.Skip("explicit high-cardinality concurrent probe only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	binding := fmt.Sprintf("cardinal_%d", time.Now().UnixNano())
	writer := openLake(t, ctx, binding, true)
	runSQL(t, ctx, writer, "CREATE TABLE lake.scale_raw(tenant VARCHAR,id VARCHAR,source VARCHAR,data VARCHAR)")
	runSQL(t, ctx, writer, "CREATE TABLE lake.progress(n BIGINT,mutation BIGINT)")
	runSQL(t, ctx, writer, "INSERT INTO lake.progress VALUES(0,0)")
	catalog := scaleCatalog{}
	projections := map[bool]string{}
	// Inferred once from a bounded shape sample; fixture types remain stable.
	for _, target := range []bool{true, false} {
		runSQL(t, ctx, writer, "CREATE TEMP TABLE ingest AS "+cardinalFixture(0, 32, target))
		spec := scaleStructure(t, ctx, writer)
		source, table := scaleFamilies[1].source, "cardinal_sources"
		if target {
			source, table = scaleFamilies[1].target, "cardinal_targets"
		}
		catalog.Sources = append(catalog.Sources, scaleInfer(t, ctx, writer, source, table))
		var shape map[string]any
		if err := json.Unmarshal([]byte(spec), &shape); err != nil {
			t.Fatal(err)
		}
		keys := []string{}
		for k := range shape {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		cols := []string{"tenant", "id", "json_keys(data) AS present_fields"}
		for _, k := range keys {
			cols = append(cols, "doc."+scaleIdentifier(k)+" AS "+scaleIdentifier("p_"+k))
		}
		projection := "SELECT " + strings.Join(cols, ",") + " FROM (SELECT *,json_transform(data," + quote(spec) + ") AS doc FROM ingest)"
		projections[target] = projection
		runSQL(t, ctx, writer, "CREATE TABLE lake."+table+" AS "+projection+" LIMIT 0")
		runSQL(t, ctx, writer, "DROP TABLE ingest")
	}
	catalog.Relationships = []scaleRelationship{{ID: "orders_owner", From: "orders", To: "customers", Keys: [][2]string{{scalePath("store"), scalePath("store")}, {scalePath("customerId"), scalePath("id")}}}}
	appendBatch := func(from, to int, target bool) error {
		if _, err := writer.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE ingest AS "+cardinalFixture(from, to, target)); err != nil {
			return err
		}
		tx, err := writer.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		table := "cardinal_sources"
		if target {
			table = "cardinal_targets"
		}
		for _, stmt := range []string{"INSERT INTO lake.scale_raw SELECT * FROM ingest", "INSERT INTO lake." + table + " " + projections[target]} {
			if _, err = tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if !target {
			if _, err = tx.ExecContext(ctx, "UPDATE lake.progress SET n=?", to); err != nil {
				return err
			}
		}
		return tx.Commit()
	}
	for i := 0; i < 300000; i += 20000 {
		if err := appendBatch(i, i+20000, true); err != nil {
			t.Fatal(err)
		}
	}
	cases := scaleCases()
	plans := []scalePlan{cases[4].Plan, cases[5].Plan, cases[13].Plan, cases[7].Plan}
	readers := []*sql.DB{openLake(t, ctx, binding, false), openLake(t, ctx, binding, false)}
	previous := 0
	for _, base := range []int{300000, 600000, 1200000} {
		for i := previous; i < base; i += 20000 {
			if err := appendBatch(i, min(i+20000, base), false); err != nil {
				t.Fatal(err)
			}
		}
		// Include replacement and explicit deletion, atomically updating raw, typed
		// and progress. They remain in force at subsequent growth levels.
		mutate := func(stage int) error {
			tx, err := writer.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			statements := []string{}
			if stage == 1 {
				statements = []string{
					"UPDATE lake.scale_raw SET data=json_merge_patch(data,'{\"lineItems\":[]}')::VARCHAR WHERE source='orders' AND CAST(split_part(id,':',2) AS BIGINT)<1000",
					"UPDATE lake.cardinal_sources SET p_lineItems=[] WHERE CAST(split_part(id,':',2) AS BIGINT)<1000",
				}
			} else {
				statements = []string{
					"DELETE FROM lake.scale_raw WHERE source='orders' AND CAST(split_part(id,':',2) AS BIGINT) BETWEEN 1000 AND 1999",
					"DELETE FROM lake.cardinal_sources WHERE CAST(split_part(id,':',2) AS BIGINT) BETWEEN 1000 AND 1999",
				}
			}
			for _, s := range statements {
				if _, err = tx.ExecContext(ctx, s); err != nil {
					return err
				}
			}
			if _, err = tx.ExecContext(ctx, "UPDATE lake.progress SET mutation=?", stage); err != nil {
				return err
			}
			return tx.Commit()
		}
		// Precompute ground truth OUTSIDE the measured interval. Readers choose it
		// using the revision they read within the query's transaction.
		oracle := map[[3]int]int64{}
		for n := base; n <= base+100000; n += 20000 {
			for m := 0; m <= 2; m++ {
				for v := range plans {
					oracle[[3]int{n, m, v}] = cardinalOracle(n, m, v)
				}
			}
		}
		type result struct {
			elapsed time.Duration
			err     error
			n, m, v int
		}
		type request struct {
			at      time.Time
			variant int
		}
		queue := make(chan request, 8)
		results := make(chan result, 2000)
		var wg sync.WaitGroup
		for _, db := range readers {
			wg.Add(1)
			go func(db *sql.DB) {
				defer wg.Done()
				for req := range queue {
					r := result{v: req.variant}
					qctx, qcancel := context.WithTimeout(ctx, 10*time.Second)
					tx, err := db.BeginTx(qctx, nil)
					if err == nil {
						err = tx.QueryRowContext(qctx, "SELECT n,mutation FROM lake.progress").Scan(&r.n, &r.m)
						var got int64
						if err == nil {
							stmt, args, e := catalog.compile(plans[req.variant], "a", true)
							err = e
							if err == nil {
								err = tx.QueryRowContext(qctx, stmt, args...).Scan(&got)
							}
						}
						if err == nil {
							expected, ok := oracle[[3]int{r.n, r.m, r.v}]
							if !ok || got != expected {
								err = fmt.Errorf("snapshot mismatch got=%d expected=%d known=%v", got, expected, ok)
							}
						}
						_ = tx.Rollback()
					}
					qcancel()
					r.err = err
					r.elapsed = time.Since(req.at)
					results <- r
				}
			}(db)
		}
		writeDone := make(chan error, 1)
		writeElapsed := make(chan time.Duration, 1)
		started := time.Now()
		go func() {
			defer func() { writeElapsed <- time.Since(started) }()
			if base == 300000 {
				for stage := 1; stage <= 2; stage++ {
					if err := mutate(stage); err != nil {
						writeDone <- err
						return
					}
				}
			}
			for i := base; i < base+100000; i += 20000 {
				if err := appendBatch(i, i+20000, false); err != nil {
					writeDone <- err
					return
				}
			}
			writeDone <- nil
		}()
		// Open-loop increasing request rate; saturation is recorded, not hidden
		// by waiting for each answer before submitting the next request.
		rate := 10
		if base == 600000 {
			rate = 25
		}
		if base == 1200000 {
			rate = 50
		}
		offered, rejected := 0, 0
		ticker := time.NewTicker(time.Second / time.Duration(rate))
		for offered < rate*20 {
			select {
			case at := <-ticker.C:
				select {
				case queue <- request{at: at, variant: offered % len(plans)}:
				default:
					rejected++
				}
				offered++
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		ticker.Stop()
		offerDuration := time.Since(started)
		close(queue)
		wg.Wait()
		close(results)
		writeErr := <-writeDone
		writeDuration := <-writeElapsed
		latencies := []time.Duration{}
		failures := 0
		sawIntermediateSnapshot := false
		snapshots := map[string]int{}
		for r := range results {
			if r.err == nil && r.n > base && r.n < base+100000 {
				sawIntermediateSnapshot = true
			}
			latencies = append(latencies, r.elapsed)
			snapshots[fmt.Sprintf("%d/%d", r.n, r.m)]++
			if r.err != nil {
				failures++
				scaleLog(t, "CARDINAL_QUERY_FAILURE", map[string]any{"error": r.err.Error(), "n": r.n, "mutation": r.m, "variant": r.v})
			}
		}
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		percentile := func(p int) int64 {
			if len(latencies) == 0 {
				return 0
			}
			return latencies[(len(latencies)-1)*p/100].Milliseconds()
		}
		var rawBytes, rawRows int64
		if err := writer.QueryRowContext(ctx, "SELECT count(*),sum(octet_length(encode(data))) FROM lake.scale_raw").Scan(&rawRows, &rawBytes); err != nil {
			t.Fatal(err)
		}
		scaleLog(t, "CARDINAL_STAGE", map[string]any{"binding": binding, "base_source_records": base, "target_records": 300000, "final_raw_records": rawRows, "raw_logical_bytes": rawBytes, "readers": 2, "offered": offered, "rejected": rejected, "completed": len(latencies), "failures": failures, "p50_ms": percentile(50), "p95_ms": percentile(95), "p99_ms": percentile(99), "elapsed_ms": time.Since(started).Milliseconds(), "observed_snapshots": snapshots, "writer_error": fmt.Sprint(writeErr)})
		scaleLog(t, "CARDINAL_LOAD", map[string]any{"base_source_records": base, "offered_rate_per_second": rate, "offer_elapsed_ms": offerDuration.Milliseconds(), "observed_intermediate_snapshot": sawIntermediateSnapshot, "writer_elapsed_ms": writeDuration.Milliseconds(), "appended_source_records": 100000, "replacements": func() int {
			if base == 300000 {
				return 1000
			}
			return 0
		}(), "deletes": func() int {
			if base == 300000 {
				return 1000
			}
			return 0
		}()})
		if failures != 0 || writeErr != nil || len(latencies) == 0 || !sawIntermediateSnapshot {
			t.Fatalf("concurrent accuracy failed: queries=%d writer=%v", failures, writeErr)
		}
		previous = base + 100000
	}
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "CARDINAL_COMPLETE", map[string]any{"peak_cgroup_bytes": strings.TrimSpace(string(peak)), "production_api": false, "independent_engines_same_process": true})
}
