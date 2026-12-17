package fileplane

// A fixed-arrival workload with real reader pins and a single serialized writer
// strand per domain. It is qualification, not a durable production dispatcher.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"jsonstorage/internal/execution/trino"
)

type mixedViews struct {
	sync.RWMutex
	pairs map[[2]int64]soakView
}

func (v *mixedViews) bind(pair MaintenancePublication, view soakView) error {
	v.Lock()
	defer v.Unlock()
	if len(v.pairs) >= 256 {
		return errors.New("mixed oracle version budget")
	}
	view.Raw, view.Items = pair.RawSnapshot, pair.ItemsSnapshot
	v.pairs[[2]int64{view.Raw, view.Items}] = view
	return nil
}
func (v *mixedViews) lookup(pair MaintenancePublication) (soakView, bool) {
	v.RLock()
	defer v.RUnlock()
	out, ok := v.pairs[[2]int64{pair.RawSnapshot, pair.ItemsSnapshot}]
	return out, ok
}

func TestMixedViewsConcurrentAndBounded(t *testing.T) {
	v := &mixedViews{pairs: map[[2]int64]soakView{}}
	var workers sync.WaitGroup
	for i := 0; i < 256; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			pair := MaintenancePublication{RawSnapshot: int64(i + 1), ItemsSnapshot: int64(i + 1000)}
			if err := v.bind(pair, soakView{Index: i}); err != nil {
				t.Error(err)
				return
			}
			view, ok := v.lookup(pair)
			if !ok || view.Index != i || view.Raw != pair.RawSnapshot || view.Items != pair.ItemsSnapshot {
				t.Errorf("incorrect pair binding: %+v", view)
			}
		}(i)
	}
	workers.Wait()
	if err := v.bind(MaintenancePublication{RawSnapshot: 9999, ItemsSnapshot: 9999}, soakView{}); err == nil {
		t.Fatal("oracle version budget exceeded")
	}
	if _, ok := v.lookup(MaintenancePublication{RawSnapshot: 9999, ItemsSnapshot: 9999}); ok {
		t.Fatal("rejected pair became visible")
	}
}

func TestComposeMixedMaintenance(t *testing.T) {
	profile := os.Getenv("FILEPLANE_MIXED")
	if profile == "" {
		t.Skip("explicit mixed-maintenance profile")
	}
	if os.Getenv("FILEPLANE_INTEGRATION") != "1" {
		t.Fatal("isolated Compose required")
	}
	count, interval := 76, 4*time.Second
	if profile == "smoke" {
		count, interval = 16, 2*time.Second
	} else if profile != "5m" {
		t.Fatal("unknown mixed profile")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 23*time.Minute)
	defer cancel()
	p, err := Open(ctx, os.Getenv("FILEPLANE_PG"), os.Getenv("FILEPLANE_S3"))
	if err != nil {
		t.Fatal(err)
	}
	defer p.DB.Close()
	c, err := trino.New(os.Getenv("FILEPLANE_TRINO"))
	if err != nil {
		t.Fatal(err)
	}
	l := &live{t: t, ctx: ctx, p: p, q: c}
	report := map[string]any{"profile": "mixed-maintenance-" + profile, "requests": count, "interval_ms": interval.Milliseconds(), "operations_per_request": 128, "readers": 2, "seed_background": 8192, "scale_qualified": false, "physical_reclamation": false, "durable_admission_queue": false, "automatic_test_maintenance": true, "partitioned": true}
	var maintenance []map[string]any
	defer func() {
		report["status"] = "passed"
		if t.Failed() {
			report["status"] = "failed"
		}
		report["maintenance"] = maintenance
		t.Logf("SOAK_EVIDENCE %s", mustJSON(report))
	}()
	l.must(p.Bootstrap(ctx))
	_, err = p.DB.ExecContext(ctx, maintenanceSQL)
	l.must(err)
	ns := fmt.Sprintf("fp_%d", time.Now().UnixNano())
	report["namespace"] = ns
	l.must(p.Catalog.CreateNamespace(ctx, []string{ns}, nil))
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "tenant_partition", Transform: iceberg.IdentityTransform{}})
	seed := soakSeed()
	bases := map[string]string{}
	snapshots := map[string]int64{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.Catalog.CreateTable(ctx, []string{ns, stage}, schema(stage), catalog.WithPartitionSpec(&spec), catalog.WithProperties(iceberg.Properties{"format-version": "2", "commit.retry.num-retries": "0", "commit.manifest-merge.enabled": "false", "write.metadata.previous-versions-max": "4", "write.metadata.delete-after-commit.enabled": "false", "write.parquet.compression-codec": "zstd"}))
		l.must(err)
		for start := 0; start < len(seed); start += 2048 {
			tbl, err = maintenanceAppend(ctx, tbl, stage, seed[start:min(start+2048, len(seed))], false)
			l.must(err)
		}
		bases[stage] = tbl.MetadataLocation()
		snapshots[stage] = tbl.CurrentSnapshot().SnapshotID
	}
	_, err = p.DB.ExecContext(ctx, `INSERT INTO qualification.file_domains(namespace,epoch,raw_location,items_location,raw_snapshot,items_snapshot) VALUES($1,1,$2,$3,$4,$5)`, ns, bases["raw"], bases["items"], snapshots["raw"], snapshots["items"])
	l.must(err)
	l.must(p.EnableLifecycle(ctx, ns))
	initial := MaintenancePlan{ns, "coalesce-seed", "a", bases}
	l.must(p.StagePartitionRebuild(ctx, c, initial, 1))
	l.must(p.AdoptPartitionRebuild(ctx, initial, 1))
	_, err = p.CloseLifecycleOperation(ctx, ns, initial.Operation, 1)
	l.must(err)
	state := map[key]Mutation{}
	oracle := &soakOracle{}
	l.must(oracle.apply(state, seed))
	views := &mixedViews{pairs: map[[2]int64]soakView{}}
	pinned, err := p.PinCurrent(ctx, ns, "long-reader")
	l.must(err)
	current := soakView{Raw: pinned.RawSnapshot, Items: pinned.ItemsSnapshot, Index: -1, Want: oracle.rows()}
	l.must(views.bind(pinned, current))
	_, err = soakCheck(ctx, c, soakReadSQL(ns, current), current.Want)
	l.must(err)

	loadCtx, loadCancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	queue := &soakQueue{}
	admissions := make(chan []soakAdmission, 1)
	readResults := make(chan []soakRead, 2)
	readErrors := make(chan error, 2)
	var readers sync.WaitGroup
	started := time.Now()
	// The workload path returns errors to the join below, before any fatal assertion.
	defer loadCancel()
	for worker := 0; worker < 2; worker++ {
		readers.Add(1)
		go func(worker int) {
			defer readers.Done()
			var observations []soakRead
			defer func() { readResults <- observations }()
			fail := func(err error) { readErrors <- err; loadCancel() }
			name := fmt.Sprintf("query-reader-%d", worker)
			last := -1
			for len(observations) < 10000 {
				select {
				case <-stop:
					return
				case <-loadCtx.Done():
					return
				default:
				}
				at := time.Now()
				pair, err := p.PinCurrent(loadCtx, ns, name)
				if err != nil {
					fail(err)
					return
				}
				view, ok := views.lookup(pair)
				if !ok || view.Index < last {
					fail(errors.New("unbound/regressed mixed reader pair"))
					return
				}
				last = view.Index
				result, err := soakCheck(loadCtx, c, soakReadSQL(ns, view), view.Want)
				if err != nil {
					fail(err)
					return
				} // Unknown/failed read retains its pin.
				if err = p.ReleasePin(loadCtx, ns, name); err != nil {
					fail(err)
					return
				}
				observations = append(observations, soakRead{view.Index, at.Sub(started).Milliseconds(), time.Since(at).Milliseconds(), result.ID, result.Stats.ProcessedRows, result.Stats.ProcessedBytes})
				timer := time.NewTimer(100 * time.Millisecond)
				select {
				case <-stop:
					timer.Stop()
					return
				case <-loadCtx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
			}
			fail(errors.New("mixed reader observation budget"))
		}(worker)
	}
	go func() {
		var offered []soakAdmission
		defer func() { queue.mu.Lock(); queue.done = true; queue.mu.Unlock(); admissions <- offered }()
		for i := 0; i < count; i++ {
			due := started.Add(time.Duration(i) * interval)
			timer := time.NewTimer(time.Until(due))
			select {
			case <-loadCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			changes := soakMutations(i)
			b, err := json.Marshal(changes)
			if err != nil {
				loadCancel()
				return
			}
			elements := 126*2 + 1 + i%2
			if i%5 == 0 {
				elements = 126*32 + 1 + i%2
			}
			at := time.Now()
			accepted := queue.offer(soakRequest{i, changes, len(b), elements, due, at})
			offered = append(offered, soakAdmission{i, accepted, len(b), max(0, at.Sub(due).Milliseconds())})
		}
	}()
	var published []soakPublication
	var workErr error
	lastProgress := started
	maintain := func(index int) error {
		began := time.Now()
		base, err := soakBases(loadCtx, p, ns)
		if err != nil {
			return err
		}
		plan := MaintenancePlan{ns, fmt.Sprintf("maintain-%d", index), "a", base}
		if err = p.StagePartitionRebuild(loadCtx, c, plan, 1); err != nil {
			return err
		}
		var pair MaintenancePublication
		for _, stage := range []string{"raw", "items"} {
			var id int64
			if err = p.DB.QueryRowContext(loadCtx, `SELECT snapshot FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3`, ns, plan.Operation, stage).Scan(&id); err != nil {
				return err
			}
			if stage == "raw" {
				pair.RawSnapshot = id
			} else {
				pair.ItemsSnapshot = id
			}
		}
		if err = views.bind(pair, current); err != nil {
			return err
		}
		if err = p.AdoptPartitionRebuild(loadCtx, plan, 1); err != nil {
			return err
		}
		if _, err = p.CloseLifecycleOperation(loadCtx, ns, plan.Operation, 1); err != nil {
			return err
		}
		base, err = soakBases(loadCtx, p, ns)
		if err != nil {
			return err
		}
		retention := MaintenancePlan{ns, fmt.Sprintf("expire-%d", index), "history", base}
		retries := 0
		for {
			prepared, err := p.PrepareRetention(loadCtx, retention, 1, 2)
			if err != nil {
				return err
			}
			err = p.CommitRetention(loadCtx, prepared)
			if errors.Is(err, ErrRetentionProtectionChanged) && retries < 7 {
				retries++
				continue
			}
			if err != nil {
				return err
			}
			break
		}
		if _, err = p.CloseLifecycleOperation(loadCtx, ns, retention.Operation, 1); err != nil {
			return err
		}
		observation := map[string]any{"after_request": index, "elapsed_ms": time.Since(began).Milliseconds(), "retention_retries": retries}
		for _, stage := range []string{"raw", "items"} {
			tbl, err := p.Catalog.LoadTable(loadCtx, []string{ns, stage})
			if err != nil {
				return err
			}
			fs, err := tbl.FS(loadCtx)
			if err != nil {
				return err
			}
			manifests, err := tbl.CurrentSnapshot().Manifests(fs)
			if err != nil {
				return err
			}
			file, err := fs.Open(tbl.MetadataLocation())
			if err != nil {
				return err
			}
			stat, err := file.Stat()
			file.Close()
			if err != nil {
				return err
			}
			if len(manifests) > 12 || len(tbl.Metadata().Snapshots()) > 6 || stat.Size() > 16384 {
				return errors.New("mixed maintenance metadata plateau budget")
			}
			inventory, err := p.PartitionInventory(loadCtx, MaintenancePlan{ns, "measure", "a", base}, stage)
			if err != nil {
				return err
			}
			observation[stage] = map[string]any{"manifests": len(manifests), "snapshots": len(tbl.Metadata().Snapshots()), "metadata_bytes": stat.Size(), "current_file_bytes": inventory.FileBytes, "data_files": inventory.Data, "delete_files": inventory.Deletes}
		}
		var connections int
		if err = p.DB.QueryRowContext(loadCtx, `SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user`).Scan(&connections); err != nil {
			return err
		}
		observation["connections"] = connections
		if connections > 16 {
			return errors.New("mixed connection budget")
		}
		maintenance = append(maintenance, observation)
		return nil
	}
	for {
		if loadCtx.Err() != nil {
			workErr = loadCtx.Err()
			break
		}
		rs, done := queue.take()
		if done {
			break
		}
		if len(rs) == 0 {
			select {
			case <-loadCtx.Done():
			case <-time.After(20 * time.Millisecond):
			}
			continue
		}
		began := time.Now()
		base, err := soakBases(loadCtx, p, ns)
		if err != nil {
			workErr = err
			break
		}
		plan := Plan{ns, fmt.Sprintf("batch-%d", rs[len(rs)-1].Index), base, nil}
		for _, r := range rs {
			plan.Mutations = append(plan.Mutations, r.Changes...)
		}
		view, event, err := publishSoak(loadCtx, p, plan)
		if err != nil {
			workErr = err
			break
		}
		if err = oracle.apply(state, plan.Mutations); err != nil {
			workErr = err
			break
		}
		view.Want = oracle.rows()
		view.Index = rs[len(rs)-1].Index
		if err = views.bind(MaintenancePublication{RawSnapshot: view.Raw, ItemsSnapshot: view.Items}, view); err != nil {
			workErr = err
			break
		}
		if err = p.Publish(loadCtx, plan, 1); err != nil {
			workErr = err
			break
		}
		if _, err = p.CloseLifecycleOperation(loadCtx, ns, plan.Operation, 1); err != nil {
			workErr = err
			break
		}
		current = view
		event.ServiceMS = time.Since(began).Milliseconds()
		for _, r := range rs {
			event.Indices = append(event.Indices, r.Index)
			event.Bytes += r.Bytes
			event.Operations += len(r.Changes)
			event.LagMS = append(event.LagMS, time.Since(r.Accepted).Milliseconds())
		}
		published = append(published, event)
		// Maintenance gets a reserved turn; new arrivals remain in the bounded queue.
		// Readers are never stopped or placed behind this writer strand.
		if len(published)%2 == 0 {
			if err = maintain(view.Index); err != nil {
				workErr = err
				break
			}
		}
		queue.finish(rs)
		if time.Since(lastProgress) > 15*time.Second {
			t.Logf("MIXED_PROGRESS groups=%d maintenance=%d last_request=%d", len(published), len(maintenance), view.Index)
			lastProgress = time.Now()
		}
	}
	if workErr == nil && len(published)%2 != 0 {
		workErr = maintain(current.Index)
	}
	drained := time.Now()
	if workErr != nil {
		loadCancel()
	}
	close(stop)
	readers.Wait()
	loadCancel()
	offered := <-admissions
	var reads []soakRead
	for i := 0; i < 2; i++ {
		reads = append(reads, (<-readResults)...)
	}
	report["publications"], report["admissions"], report["reads"] = published, offered, reads
	report["summary"] = soakSummary(offered, published, reads, count, drained.Sub(started))
	queue.mu.Lock()
	report["peak_pending"], report["peak_pending_bytes"], report["pending_after_drain"] = queue.peak, queue.peakBytes, queue.pending
	queue.mu.Unlock()
	report["load_elapsed_ms"] = drained.Sub(started).Milliseconds()
	var readerFailures []string
	for len(readErrors) > 0 {
		readErr := <-readErrors
		readerFailures = append(readerFailures, readErr.Error())
		if workErr == nil || errors.Is(workErr, context.Canceled) {
			workErr = readErr
		}
	}
	report["reader_failures"] = readerFailures
	if workErr != nil {
		report["failure"] = workErr.Error()
		t.Fatal(workErr)
	}
	if len(offered) != count {
		t.Fatal("incomplete arrival window")
	}
	for _, a := range offered {
		if !a.Accepted {
			t.Fatal("mixed capacity gate: refused input")
		}
	}
	if queue.pending != 0 || len(reads) < count || len(maintenance) < count/8 {
		t.Fatal("mixed completion/reader/maintenance coverage")
	}
	l.must(soakFinalOracle(ctx, p, c, ns, state))
	_, err = soakCheck(ctx, c, soakReadSQL(ns, soakView{Raw: pinned.RawSnapshot, Items: pinned.ItemsSnapshot}), views.pairs[[2]int64{pinned.RawSnapshot, pinned.ItemsSnapshot}].Want)
	l.must(err)
	l.must(p.ReleasePin(ctx, ns, "long-reader"))
	report["final_full_raw_array_and_long_reader_exact"] = true
	mem, err := selfMemory()
	l.must(err)
	report["writer_memory"] = mem
	if mem["max"] != 3<<30 || mem["event_oom"] != 0 || mem["event_oom_kill"] != 0 || mem["event_max"] != 0 || mem["peak"] > mem["max"]*95/100 {
		t.Fatal("mixed writer memory gate")
	}
}
