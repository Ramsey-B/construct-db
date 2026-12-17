package architecture

// Fixed-data, read-only capacity diagnosis. Reuses a completed cardinal fixture;
// unlike the concurrent growth probe, size does not change with offered load.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func capacityCPU() map[string]int64 {
	b, _ := os.ReadFile("/sys/fs/cgroup/cpu.stat")
	out := map[string]int64{}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 {
			out[f[0]], _ = strconv.ParseInt(f[1], 10, 64)
		}
	}
	return out
}

func capacityPercentile(v []time.Duration, p int) int64 {
	if len(v) == 0 {
		return 0
	}
	x := append([]time.Duration{}, v...)
	sort.Slice(x, func(i, j int) bool { return x[i] < x[j] })
	return x[(len(x)-1)*p/100].Microseconds()
}

func capacityProfile(t *testing.T, ctx context.Context, db *sql.DB, c scaleCatalog, plans []scalePlan, n, m int) {
	t.Helper()
	for v, p := range plans {
		stmt, args, err := c.compile(p, "a", true)
		if err != nil {
			t.Fatal(err)
		}
		path := fmt.Sprintf("/tmp/capacity-profile-%d.json", v)
		runSQL(t, ctx, db, "SET enable_profiling='json'")
		runSQL(t, ctx, db, "SET profiling_output="+quote(path))
		var got int64
		if err := db.QueryRowContext(ctx, stmt, args...).Scan(&got); err != nil {
			t.Fatal(err)
		}
		runSQL(t, ctx, db, "PRAGMA disable_profiling")
		if got != cardinalOracle(n, m, v) {
			t.Fatal("profile answer mismatch", v, got)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var pmap map[string]any
		if err := json.Unmarshal(b, &pmap); err != nil {
			t.Fatal(err)
		}
		operators := []any{}
		var walk func(map[string]any)
		walk = func(node map[string]any) {
			if name, ok := node["operator_name"]; ok {
				operators = append(operators, map[string]any{"name": name, "seconds": node["operator_timing"], "rows_scanned": node["operator_rows_scanned"], "cardinality": node["operator_cardinality"], "extra": node["extra_info"]})
			}
			children, _ := node["children"].([]any)
			for _, child := range children {
				if x, ok := child.(map[string]any); ok {
					walk(x)
				}
			}
		}
		walk(pmap)
		scaleLog(t, "CAPACITY_PROFILE", map[string]any{"variant": v, "count": got, "cpu_seconds": pmap["cpu_time"], "latency_seconds": pmap["latency"], "bytes_read": pmap["total_bytes_read"], "rows_scanned": pmap["cumulative_rows_scanned"], "operators": operators})
	}
}

func TestScaleCapacity(t *testing.T) {
	if os.Getenv("ARCHITECTURE_SCALE_CAPACITY") != "1" {
		t.Skip("explicit fixed-data capacity diagnosis only")
	}
	binding := os.Getenv("SCALE_CAPACITY_BINDING")
	if !regexp.MustCompile(`^cardinal_[0-9]{10,20}$`).MatchString(binding) {
		t.Fatal("requires a retained completed cardinal fixture namespace")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	control := openLake(t, ctx, binding, false)
	var n, m int
	if err := control.QueryRowContext(ctx, "SELECT n,mutation FROM lake.progress").Scan(&n, &m); err != nil {
		t.Fatal(err)
	}
	if n != 1300000 || m != 2 {
		t.Fatal("requires completed largest fixture", n, m)
	}
	catalog := scaleCatalog{}
	for _, s := range []struct{ id, table string }{{"orders", "cardinal_sources"}, {"customers", "cardinal_targets"}} {
		runSQL(t, ctx, control, "CREATE OR REPLACE TEMP TABLE ingest AS SELECT id,data FROM lake.scale_raw WHERE source="+quote(s.id)+" AND CAST(split_part(id,':',2) AS BIGINT)>=2000 LIMIT 32")
		catalog.Sources = append(catalog.Sources, scaleInfer(t, ctx, control, s.id, s.table))
	}
	catalog.Relationships = []scaleRelationship{{ID: "orders_owner", From: "orders", To: "customers", Keys: [][2]string{{scalePath("store"), scalePath("store")}, {scalePath("customerId"), scalePath("id")}}}}
	cases := scaleCases()
	plans := []scalePlan{cases[4].Plan, cases[5].Plan, cases[13].Plan, cases[7].Plan}
	expected := []int64{}
	for v := range plans {
		expected = append(expected, cardinalOracle(n, m, v))
	}
	scaleLog(t, "CAPACITY_DATA", map[string]any{"binding": binding, "n": n, "mutation": m, "expected_by_variant": expected, "target_records": 300000, "reader_threads": 2, "per_engine_managed_memory_bytes": 256000000, "writer": false, "same_process": true})
	capacityProfile(t, ctx, control, catalog, plans, n, m)
	control.Close()
	for _, workers := range []int{1, 2, 4} {
		readers := []*sql.DB{}
		for i := 0; i < workers; i++ {
			readers = append(readers, openLake(t, ctx, binding, false))
		}
		// Warm each query/engine before timing; explicitly NOT a cold-read test.
		for _, db := range readers {
			for v, p := range plans {
				stmt, args, err := catalog.compile(p, "a", true)
				if err != nil {
					t.Fatal(err)
				}
				var count int64
				if err := db.QueryRowContext(ctx, stmt, args...).Scan(&count); err != nil || count != expected[v] {
					t.Fatal("warmup mismatch", count, err)
				}
			}
		}
		for _, rate := range []int{10, 25, 50} {
			type request struct {
				at      time.Time
				variant int
			}
			type result struct {
				variant                           int
				queue, execution, snapshot, total time.Duration
				err                               error
			}
			queue := make(chan request, 8)
			results := make(chan result, rate*10)
			var wg sync.WaitGroup
			for _, db := range readers {
				wg.Add(1)
				go func(db *sql.DB) {
					defer wg.Done()
					for q := range queue {
						start := time.Now()
						r := result{variant: q.variant, queue: start.Sub(q.at)}
						qctx, qcancel := context.WithDeadline(ctx, q.at.Add(10*time.Second))
						tx, err := db.BeginTx(qctx, nil)
						if err == nil {
							var gotN, gotM int
							err = tx.QueryRowContext(qctx, "SELECT n,mutation FROM lake.progress").Scan(&gotN, &gotM)
							r.snapshot = time.Since(start)
							if err == nil && (gotN != n || gotM != m) {
								err = fmt.Errorf("fixture mutated during fixed-data measurement")
							}
							if err == nil {
								stmt, args, e := catalog.compile(plans[q.variant], "a", true)
								err = e
								var count int64
								if err == nil {
									err = tx.QueryRowContext(qctx, stmt, args...).Scan(&count)
								}
								if err == nil && count != expected[q.variant] {
									err = fmt.Errorf("answer mismatch variant=%d got=%d want=%d", q.variant, count, expected[q.variant])
								}
							}
							_ = tx.Rollback()
						}
						qcancel()
						r.execution = time.Since(start)
						r.total = time.Since(q.at)
						r.err = err
						results <- r
					}
				}(db)
			}
			cpuBefore := capacityCPU()
			started := time.Now()
			offered, rejected, maxQueue := 0, 0, 0
			ticker := time.NewTicker(time.Second / time.Duration(rate))
			for offered < rate*10 {
				select {
				case at := <-ticker.C:
					select {
					case queue <- request{at, offered % len(plans)}:
					default:
						rejected++
					}
					offered++
					maxQueue = max(maxQueue, len(queue))
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			ticker.Stop()
			offerElapsed := time.Since(started)
			close(queue)
			wg.Wait()
			elapsed := time.Since(started)
			close(results)
			cpuAfter := capacityCPU()
			latencies, execution, waits, snapshots := []time.Duration{}, []time.Duration{}, []time.Duration{}, []time.Duration{}
			variantDur := make([]time.Duration, 4)
			variantCount := make([]int, 4)
			failures := 0
			for r := range results {
				latencies = append(latencies, r.total)
				execution = append(execution, r.execution)
				waits = append(waits, r.queue)
				snapshots = append(snapshots, r.snapshot)
				variantDur[r.variant] += r.execution
				variantCount[r.variant]++
				if r.err != nil {
					failures++
					scaleLog(t, "CAPACITY_ERROR", map[string]any{"error": r.err.Error(), "variant": r.variant})
				}
			}
			means := []int64{}
			for v := range plans {
				mean := int64(0)
				if variantCount[v] > 0 {
					mean = (variantDur[v] / time.Duration(variantCount[v])).Microseconds()
				}
				means = append(means, mean)
			}
			cpuDelta := map[string]int64{}
			for k, v := range cpuAfter {
				cpuDelta[k] = v - cpuBefore[k]
			}
			scaleLog(t, "CAPACITY_STAGE", map[string]any{"workers": workers, "offered_rate": rate, "offered": offered, "rejected": rejected, "completed": len(latencies), "failures": failures, "offer_ms": offerElapsed.Milliseconds(), "drain_ms": elapsed.Milliseconds(), "completed_per_second": float64(len(latencies)) / elapsed.Seconds(), "p95_total_us": capacityPercentile(latencies, 95), "p95_execution_us": capacityPercentile(execution, 95), "p95_queue_us": capacityPercentile(waits, 95), "p95_snapshot_us": capacityPercentile(snapshots, 95), "max_queue": maxQueue, "variant_completed": variantCount, "variant_mean_execution_us": means, "cgroup_cpu_delta": cpuDelta, "mean_cpu_cores": float64(cpuDelta["usage_usec"]) / float64(elapsed.Microseconds())})
			if failures != 0 || len(latencies) == 0 {
				t.Fatal("capacity correctness gate failed", failures)
			}
		}
		for _, db := range readers {
			db.Close()
		}
	}
	peak, _ := os.ReadFile("/sys/fs/cgroup/memory.peak")
	scaleLog(t, "CAPACITY_COMPLETE", map[string]any{"peak_cgroup_bytes": strings.TrimSpace(string(peak)), "zero_rejection_capacity_gate": false, "production_api": false})
}
