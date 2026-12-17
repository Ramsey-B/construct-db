package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

type trafficMaintenance struct {
	Job, Attempt           int
	Kind, Outcome          string
	ScheduledMS, ElapsedMS float64
	Result                 compactResult
}

type trafficProgress struct {
	deleteCommits int
	sync.Mutex
	attempts                                                                  []trafficMaintenance
	done, dataCommits, manifestCommits, overlappingWrites, overlappingQueries int
	inflight                                                                  bool
	maxAge                                                                    float64
	exclusiveMS                                                               []float64
	admittedDuringMaintenance                                                 int
	queryPhases                                                               []map[string]any
	resources                                                                 []map[string]any
}

// Resolves a pinned cut to original inputs, checks exact raw bytes as well as
// identity/revision/deletion, and never derives expected JSON using engine SQL.
func trafficOracle(ctx context.Context, warehouse string, c jsonprofile.Collection, cut lakerecords.QueryCut, state *workloadState, minimum map[jsonprofile.RecordKey]int64) (map[string]map[string]string, error) {
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return trafficOracleDB(ctx, db, c, cut, state, minimum)
}

func trafficOracleDB(ctx context.Context, db *sql.DB, c jsonprofile.Collection, cut lakerecords.QueryCut, state *workloadState, minimum map[jsonprofile.RecordKey]int64) (map[string]map[string]string, error) {
	raw := map[string]map[string]string{c.CollectionID: {}}
	for _, snap := range cut.Snapshots() {
		rows, e := db.QueryContext(ctx, `SELECT record_id,revision,deleted,raw_bytes FROM iceberg_scan(?,snapshot_from_id:=?)`, snap.MetadataLocation, snap.SnapshotID)
		if e != nil {
			return nil, e
		}
		seen := map[string]bool{}
		for rows.Next() {
			var id string
			var revision int64
			var deleted bool
			var body []byte
			if e = rows.Scan(&id, &revision, &deleted, &body); e != nil {
				break
			}
			key := jsonprofile.RecordKey{Collection: c, RecordID: id}
			state.Lock()
			v, ok := state.history[key][revision]
			state.Unlock()
			if !ok || seen[id] || v.deleted != deleted || revision < minimum[key] || string(body) != v.raw {
				e = fmt.Errorf("pinned identity/raw/revision mismatch %s/%d", id, revision)
				break
			}
			seen[id] = true
			delete(minimum, key)
			if !deleted {
				raw[c.CollectionID][id] = v.raw
			}
		}
		if e == nil {
			e = rows.Err()
		}
		rows.Close()
		if e != nil {
			return nil, e
		}
	}
	if len(minimum) != 0 {
		return nil, fmt.Errorf("missed %d acknowledged keys", len(minimum))
	}
	return raw, nil
}

func trafficAnswerMatches(got, want lakerecords.QueryResult) bool {
	sortQueryGroups(got.Groups)
	return got.Complete && got.Count == want.Count && reflect.DeepEqual(got.Sum, want.Sum) && reflect.DeepEqual(got.Records, want.Records) && reflect.DeepEqual(got.Groups, want.Groups)
}

func TestLakeMaintenanceTraffic(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_MAINTENANCE_TRAFFIC") != "1" || os.Getenv("LAKE_SCOPED_COMMIT") != "1" {
		t.Skip("explicit frozen hot-table maintenance/traffic qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 210*time.Second)
	defer cancel()
	warehouse, _, a, c, ids := scopedFixture(t, 10)
	before := batchState(t, warehouse)
	for pass := 0; pass < 3; pass++ {
		r := compactRun(t, warehouse, before.table, fmt.Sprintf("traffic-seed-cluster-%d", pass), "-kind", "bucket-manifests")
		if r.Noop {
			break
		}
		if pass == 2 {
			t.Fatal("bounded seed manifest repair did not converge")
		}
	}
	before = batchState(t, warehouse)
	held := compactRows(t, warehouse, before)
	// Failed-job accounting must work before the measured concurrent run.
	budgetCmd := compactCommand(ctx, warehouse, before.table, "traffic-budget-refusal", "http://catalog:8181/catalog", "-kind", "bucket-manifests", "-metadata-budget", "1", "-report-errors")
	var budgetOut, budgetErr bytes.Buffer
	budgetCmd.Stdout, budgetCmd.Stderr = &budgetOut, &budgetErr
	budgetFailure := budgetCmd.Run()
	var budgetResult compactResult
	if budgetFailure == nil || json.Unmarshal(budgetOut.Bytes(), &budgetResult) != nil || budgetResult.TotalIO.Opens == 0 || !strings.Contains(budgetErr.String(), "budget exhausted") || batchState(t, warehouse).snapshot != before.snapshot {
		t.Fatalf("failed-job I/O evidence missing or refusal published: %v %s", budgetFailure, budgetErr.String())
	}
	t.Logf("TRAFFIC_FAILED_IO_PROBE %s", budgetOut.String())
	state := &workloadState{history: map[jsonprofile.RecordKey]map[int64]workloadVersion{}, minimum: map[jsonprofile.RecordKey]int64{}, writes: map[string]workloadWrite{}, completed: map[string]bool{}, publicationPhases: map[string]workloadPhase{}}
	nextRevision := map[string]int64{}
	for bucket, names := range ids {
		for i, id := range names {
			key := jsonprofile.RecordKey{Collection: c, RecordID: id}
			state.history[key] = map[int64]workloadVersion{1: {raw: workloadRaw(i, 0)}}
			rev := int64(1)
			if bucket == 0 && i%16 == 0 {
				rev = 2
				v := workloadVersion{raw: workloadRaw(i, 1)}
				if i == 0 {
					v = workloadVersion{deleted: true}
				}
				state.history[key][2] = v
			}
			state.minimum[key], nextRevision[id] = rev, rev
		}
	}
	control := queueControl(t)
	var seeded int64
	if err := control.QueryRowContext(ctx, `SELECT max(seq) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&seeded); err != nil {
		t.Fatal(err)
	}
	readers := []*lakerecords.QueryReader{lakeQueryReader(t, a, warehouse), lakeQueryReader(t, a, warehouse)}
	progress := &trafficProgress{}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	errorsCh := make(chan error, 16)
	fail := func(err error) {
		select {
		case errorsCh <- err:
		default:
		}
		stop()
	}
	start := time.Now().Add(time.Second)
	var workers, clients sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				fds, _ := os.ReadDir("/proc/self/fd")
				tasks, _ := os.ReadDir("/proc/self/task")
				sockets, _ := os.ReadFile("/proc/net/sockstat")
				progress.Lock()
				progress.resources = append(progress.resources, map[string]any{"elapsed_ms": float64(time.Since(start)) / float64(time.Millisecond), "fds": len(fds), "threads": len(tasks), "sockets": string(sockets)})
				progress.Unlock()
			}
		}
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		trace := lakerecords.WithPublicationObserver(runCtx, func(e lakerecords.PublicationEvent) {
			if e.Started {
				return
			}
			state.Lock()
			p := state.publicationPhases[e.Phase]
			p.Attempts++
			p.Records += e.Records
			p.TotalMS += float64(e.Elapsed) / float64(time.Millisecond)
			state.publicationPhases[e.Phase] = p
			state.Unlock()
		})
		_ = a.Run(trace, 20*time.Millisecond, func(e error) {
			if runCtx.Err() == nil {
				state.Lock()
				state.workerErrors++
				state.Unlock()
				t.Logf("traffic publisher retry: %v", e)
			}
		})
	}()
	workers.Add(1)
	go func() {
		defer workers.Done()
		for workloadWait(runCtx, time.Now().Add(100*time.Millisecond)) == nil {
			rows, err := control.QueryContext(runCtx, `SELECT operation_id,revision,payload_revision FROM lake_admission.receipts WHERE namespace=$1 AND seq>$2 AND complete`, warehouse, seeded)
			if err != nil {
				if runCtx.Err() == nil {
					fail(err)
				}
				return
			}
			for rows.Next() {
				var op string
				var revision, physical int64
				if err = rows.Scan(&op, &revision, &physical); err != nil {
					break
				}
				state.Lock()
				w, exists := state.writes[op]
				if !exists || revision != w.revision || physical != revision {
					state.Unlock()
					err = fmt.Errorf("unexpected completed receipt revision")
					break
				}
				if !state.completed[op] {
					state.completed[op] = true
					if revision > state.minimum[w.w.Key] {
						state.minimum[w.w.Key] = revision
					}
					state.writeMS = append(state.writeMS, float64(time.Since(w.scheduled))/float64(time.Millisecond))
					progress.Lock()
					if progress.inflight {
						progress.overlappingWrites++
					}
					progress.Unlock()
				}
				state.Unlock()
			}
			if err == nil {
				err = rows.Err()
			}
			rows.Close()
			if err != nil {
				fail(err)
				return
			}
			var pending int
			var age float64
			err = control.QueryRowContext(runCtx, `SELECT count(*),coalesce(max(extract(epoch FROM(clock_timestamp()-created_at))),0) FROM lake_admission.receipts WHERE namespace=$1 AND NOT complete`, warehouse).Scan(&pending, &age)
			if err != nil {
				if runCtx.Err() == nil {
					fail(err)
				}
				return
			}
			state.Lock()
			if age > state.maxPendingSeconds {
				state.maxPendingSeconds = age
			}
			state.Unlock()
			progress.Lock()
			maintenanceAge := 0.0
			if progress.done < 12 {
				maintenanceAge = max(0, time.Since(start.Add(time.Duration(2+5*progress.done)*time.Second)).Seconds())
			}
			progress.maxAge = max(progress.maxAge, maintenanceAge)
			progress.Unlock()
			if age > 10 || maintenanceAge > 10 {
				fail(fmt.Errorf("backlog gate: pending=%d age=%.3fs maintenance_age=%.3fs", pending, age, maintenanceAge))
				return
			}
		}
	}()
	clients.Add(1)
	go func() {
		defer clients.Done()
		for i := 0; i < 600; i++ {
			scheduled := start.Add(time.Duration(i) * 100 * time.Millisecond)
			if workloadWait(runCtx, scheduled) != nil {
				return
			}
			id := ids[0][i%64]
			key := jsonprofile.RecordKey{Collection: c, RecordID: id}
			op, err := a.IssueOperation(runCtx, key)
			if err != nil {
				fail(err)
				return
			}
			w := lakerecords.Write{Key: key, OperationID: op, Raw: []byte(workloadRaw(i%64, i+2))}
			if (i/64)%4 == 2 {
				w.Delete, w.Raw = true, nil
			}
			nextRevision[id]++
			rev := nextRevision[id]
			state.Lock()
			state.history[key][rev] = workloadVersion{raw: string(w.Raw), deleted: w.Delete}
			state.writes[op] = workloadWrite{w: w, scheduled: scheduled, revision: rev}
			state.Unlock()
			if _, err = a.Submit(runCtx, []lakerecords.Write{w}); err != nil {
				fail(err)
				return
			}
			progress.Lock()
			if progress.inflight {
				progress.admittedDuringMaintenance++
			}
			progress.Unlock()
		}
	}()
	for client, reader := range readers {
		clients.Add(1)
		go func(client int, reader *lakerecords.QueryReader) {
			defer clients.Done()
			var oracle *sql.DB
			defer func() {
				if oracle != nil {
					oracle.Close()
				}
			}()
			base := workloadCatalog(c.TenantID).Collections["devices"]
			cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: base}, Relations: map[string]lakerecords.QueryRelation{"self": {Left: c.CollectionID, Right: c.CollectionID, Pairs: []lakerecords.QueryPair{{Left: "owner", Right: "key"}, {Left: "realm", Right: "realm"}}}}}
			for i := 0; i < 60; i++ {
				scheduled := start.Add(time.Duration(i)*time.Second + time.Duration(client)*500*time.Millisecond)
				if workloadWait(runCtx, scheduled) != nil {
					return
				}
				queryStarted := time.Now()
				plan, _ := workloadPlan((2*i + client) % 6)
				if plan.Relation != "" {
					plan.Relation = "self"
				} else {
					plan.Collection = c.CollectionID
				}
				minimum := map[jsonprofile.RecordKey]int64{}
				state.Lock()
				for key, rev := range state.minimum {
					minimum[key] = rev
				}
				state.Unlock()
				cut, err := reader.Capture(runCtx, c.TenantID, []string{c.CollectionID}, nil)
				if err != nil {
					fail(err)
					return
				}
				executeStarted := time.Now()
				got, err := reader.Execute(runCtx, cut, cat, plan, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
				executeMS := float64(time.Since(executeStarted)) / float64(time.Millisecond)
				if err != nil {
					fail(fmt.Errorf("traffic query %d/%d: %w", client, i, err))
					return
				}
				latency := float64(time.Since(scheduled)) / float64(time.Millisecond)
				oracleStarted := time.Now()
				var raw map[string]map[string]string
				if os.Getenv("LAKE_QUERY_REUSE") == "1" {
					if oracle == nil {
						oracle, err = recordOpener(warehouse)(runCtx)
					}
					if err == nil {
						raw, err = trafficOracleDB(runCtx, oracle, c, cut, state, minimum)
					}
				} else {
					raw, err = trafficOracle(runCtx, warehouse, c, cut, state, minimum)
				}
				oracleMS := float64(time.Since(oracleStarted)) / float64(time.Millisecond)
				progress.Lock()
				phase := map[string]any{"client": client, "index": i, "queue_ms": float64(queryStarted.Sub(scheduled)) / float64(time.Millisecond), "capture_setup_ms": float64(executeStarted.Sub(queryStarted)) / float64(time.Millisecond), "execute_ms": executeMS, "oracle_ms": oracleMS, "oracle_ok": err == nil}
				progress.queryPhases = append(progress.queryPhases, phase)
				progress.Unlock()
				if err != nil {
					fail(err)
					return
				}
				checkerStarted := time.Now()
				want := queryOracle(t, raw, cat, plan)
				if !trafficAnswerMatches(got, want) {
					fail(fmt.Errorf("wrong traffic answer %d/%d", client, i))
					return
				}
				progress.Lock()
				phase["checker_ms"] = float64(time.Since(checkerStarted)) / float64(time.Millisecond)
				progress.Unlock()
				heldStarted := time.Now()
				if i%10 == 0 {
					again, e := reader.Execute(runCtx, cut, cat, plan, lakerecords.QueryLimits{Rows: 1000, Bytes: 8 << 20})
					if e != nil || !trafficAnswerMatches(again, want) {
						fail(fmt.Errorf("held traffic cut changed: %v", e))
						return
					}
				}
				state.Lock()
				state.queryMS = append(state.queryMS, latency)
				state.Unlock()
				progress.Lock()
				phase["held_check_ms"] = float64(time.Since(heldStarted)) / float64(time.Millisecond)
				if progress.inflight {
					progress.overlappingQueries++
				}
				progress.Unlock()
			}
		}(client, reader)
	}
	clients.Add(1)
	go func() {
		defer clients.Done()
		if os.Getenv("LAKE_MAINTENANCE_HANDOFF") == "1" {
			runHandoffTraffic(t, runCtx, a, c, warehouse, start, progress, fail)
			return
		}
		for job := 0; job < 12; job++ {
			scheduled := start.Add(time.Duration(2+5*job) * time.Second)
			if workloadWait(runCtx, scheduled) != nil {
				return
			}
			kind := "data"
			if job%2 == 1 {
				kind = "bucket-manifests"
			}
			var args []string
			var operation string
			recoverUnknown := false
			completed := false
			for attempt := 0; attempt < 3; attempt++ {
				if !recoverUnknown {
					operation = fmt.Sprintf("traffic-%d-%d", job, attempt)
					args = []string{"-kind", kind}
					if kind == "data" {
						args = []string{"-scoped-commit", "-snapshot-current", "-partition-spec", "0", "-bucket", "0", "-data-files", "2"}
					}
					args = append(args, "-report-errors")
				}
				jobCtx, done := context.WithDeadline(runCtx, scheduled.Add(10*time.Second))
				cmd := compactCommand(jobCtx, warehouse, before.table, operation, "http://catalog:8181/catalog", args...)
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				progress.Lock()
				progress.inflight = true
				progress.Unlock()
				began := time.Now()
				err := cmd.Run()
				done()
				progress.Lock()
				progress.inflight = false
				progress.Unlock()
				entry := trafficMaintenance{Job: job, Attempt: attempt, Kind: kind, Outcome: "success", ScheduledMS: float64(time.Since(scheduled)) / float64(time.Millisecond), ElapsedMS: float64(time.Since(began)) / float64(time.Millisecond)}
				decode := json.Unmarshal(stdout.Bytes(), &entry.Result)
				if err != nil {
					entry.Outcome = strings.TrimSpace(stderr.String())
				}
				progress.Lock()
				progress.attempts = append(progress.attempts, entry)
				progress.Unlock()
				wire, _ := json.Marshal(entry)
				t.Logf("TRAFFIC_MAINTENANCE %s", wire)
				if runCtx.Err() != nil {
					return
				}
				if decode != nil {
					fail(fmt.Errorf("maintenance result unavailable (including failed-job IO): %v / %v", decode, err))
					return
				}
				if err == nil {
					if entry.ScheduledMS > 10000 {
						fail(fmt.Errorf("maintenance job %d exceeded 10s age", job))
						return
					}
					progress.Lock()
					progress.done++
					if !entry.Result.Noop {
						if kind == "data" {
							progress.dataCommits++
						} else {
							progress.manifestCommits++
						}
					}
					progress.Unlock()
					completed = true
					break
				}
				recoverUnknown = strings.Contains(entry.Outcome, "outcome unknown")
				if recoverUnknown && kind == "data" {
					var snapshot int64
					var spec, bucket int
					if _, e := fmt.Sscanf(entry.Result.Scope, "snapshot=%d;spec=%d;bucket=%d", &snapshot, &spec, &bucket); e != nil || snapshot <= 0 || spec != 0 || bucket != 0 {
						fail(fmt.Errorf("unknown outcome has no frozen scope"))
						return
					}
					args = append(scopedArgs(batchTableState{snapshot: snapshot}), "-report-errors")
				}
				if !recoverUnknown && !strings.Contains(entry.Outcome, "snapshot conflict") {
					fail(fmt.Errorf("maintenance failed: %s", entry.Outcome))
					return
				}
			}
			if !completed {
				fail(fmt.Errorf("maintenance job %d exhausted three attempts", job))
				return
			}
		}
	}()
	clientDone := make(chan struct{})
	go func() { clients.Wait(); close(clientDone) }()
	select {
	case <-clientDone:
	case <-runCtx.Done():
	case <-time.After(time.Until(start.Add(75 * time.Second))):
		fail(fmt.Errorf("traffic completion tail exceeded"))
	}
	if runCtx.Err() == nil {
		_ = workloadWait(runCtx, start.Add(60*time.Second))
		for time.Now().Before(start.Add(75 * time.Second)) {
			state.Lock()
			done := len(state.completed) == 600
			state.Unlock()
			if done || workloadWait(runCtx, time.Now().Add(100*time.Millisecond)) != nil {
				break
			}
		}
	}
	stop()
	clients.Wait()
	workers.Wait()
	// Preserve the first workload failure before the independent held-cut check:
	// that check can itself fail and must not erase the original stop reason.
	var stopError error
	select {
	case stopError = <-errorsCh:
	default:
	}
	report := map[string]any{"warehouse": warehouse, "offered": len(state.writes), "completed": len(state.completed), "queries": len(state.queryMS), "write_p95_ms": workloadP95(state.writeMS), "query_p95_ms": workloadP95(state.queryMS), "max_pending_seconds": state.maxPendingSeconds, "worker_errors": state.workerErrors, "publication_phases": state.publicationPhases, "maintenance_jobs": progress.done, "maintenance_attempts": len(progress.attempts), "data_commits": progress.dataCommits, "manifest_commits": progress.manifestCommits, "max_maintenance_age_seconds": progress.maxAge, "writes_during_maintenance": progress.overlappingWrites, "queries_during_maintenance": progress.overlappingQueries, "elapsed_seconds": time.Since(start).Seconds()}
	report["maintenance_handoff"] = os.Getenv("LAKE_MAINTENANCE_HANDOFF") == "1"
	if stopError != nil {
		report["stop_error"] = stopError.Error()
	}
	report["delete_consolidations"] = progress.deleteCommits
	report["maintenance_reuse"] = os.Getenv("LAKE_MAINTENANCE_REUSE") == "1"
	report["query_reuse"] = os.Getenv("LAKE_QUERY_REUSE") == "1"
	report["query_protection"] = os.Getenv("LAKE_QUERY_PROTECTION") == "1"
	report["query_phases"] = progress.queryPhases
	report["resources"] = progress.resources
	report["exclusive_execution_ms"] = progress.exclusiveMS
	report["admitted_during_maintenance"] = progress.admittedDuringMaintenance
	report["write_overlap_semantics"] = "receipt completions observed by polling during execution, not simultaneous table commits"
	wire, _ := json.Marshal(report)
	t.Logf("MAINTENANCE_TRAFFIC_RESULT %s", wire)
	assertCompactRows(t, warehouse, before, held)
	if stopError != nil {
		t.Fatal(stopError)
	}
	if len(state.completed) != 600 || len(state.queryMS) != 120 || workloadP95(state.writeMS) > 2000 || workloadP95(state.queryMS) > 5000 || state.maxPendingSeconds > 10 || progress.done != 12 || progress.dataCommits < 2 || progress.manifestCommits < 2 || progress.maxAge > 10 || progress.overlappingWrites == 0 || progress.overlappingQueries == 0 {
		t.Fatal("frozen maintenance/traffic gate failed; retain fixture")
	}
}
