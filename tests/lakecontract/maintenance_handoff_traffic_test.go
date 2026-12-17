package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Same finite workload/gates as the retained uncoordinated failure. Only the
// publication ownership changes. Automatic recovery consumes durable requests;
// this fixture's twelve timed offers are not a production enqueue policy.
func runHandoffTraffic(t *testing.T, ctx context.Context, a *lakerecords.Admission, c jsonprofile.Collection, warehouse string, start time.Time, p *trafficProgress, fail func(error)) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var mu sync.Mutex
	attempts := map[int64]int{}
	var current trafficMaintenance
	command := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(j lakerecords.MaintenanceJob, b []byte, err error) {
		mu.Lock()
		defer mu.Unlock()
		if e := json.Unmarshal(b, &current.Result); e != nil && ctx.Err() == nil {
			fail(fmt.Errorf("maintenance failed-job I/O unavailable: %w", e))
		}
	})
	executor := handoffHook{MaintenanceExecutor: command, execute: func(jobCtx context.Context, j lakerecords.MaintenanceJob) (lakerecords.MaintenanceOutcome, error) {
		mu.Lock()
		attempt := attempts[j.Generation]
		attempts[j.Generation]++
		if attempt >= 3 {
			mu.Unlock()
			e := fmt.Errorf("maintenance generation %d exhausted three attempts", j.Generation)
			fail(e)
			return lakerecords.MaintenanceOutcome{}, e
		}
		current = trafficMaintenance{Job: int(j.Generation) - 1, Attempt: attempt, Kind: j.Spec.Kind, Outcome: "success"}
		mu.Unlock()
		p.Lock()
		p.inflight = true
		p.Unlock()
		began := time.Now()
		result, err := command.Execute(jobCtx, j)
		elapsed := float64(time.Since(began)) / float64(time.Millisecond)
		mu.Lock()
		entry := current
		entry.ElapsedMS = elapsed
		entry.ScheduledMS = float64(time.Since(start.Add(time.Duration(2+5*entry.Job)*time.Second))) / float64(time.Millisecond)
		if err != nil {
			entry.Outcome = err.Error()
		}
		mu.Unlock()
		p.Lock()
		p.inflight = false
		p.exclusiveMS = append(p.exclusiveMS, elapsed)
		p.attempts = append(p.attempts, entry)
		p.Unlock()
		wire, _ := json.Marshal(entry)
		t.Logf("TRAFFIC_MAINTENANCE %s", wire)
		if err != nil && attempt == 2 {
			fail(fmt.Errorf("maintenance generation %d exhausted three attempts: %w", j.Generation, err))
		}
		return result, err
	}}
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- a.RunMaintenance(ctx, executor, 20*time.Millisecond, func(err error) {
			if ctx.Err() == nil {
				t.Logf("traffic maintenance retry: %v", err)
			}
		})
	}()
	defer func() { cancel(); <-workerDone }()
	for i := 0; i < 12; i++ {
		scheduled := start.Add(time.Duration(2+5*i) * time.Second)
		if workloadWait(ctx, scheduled) != nil {
			return
		}
		kind := "data"
		if i%2 == 1 {
			kind = "bucket-manifests"
		}
		job, err := a.RequestMaintenance(ctx, c, int64(i), lakerecords.MaintenanceSpec{Version: 1, Kind: kind})
		if err != nil {
			fail(err)
			return
		}
		for {
			status, e := a.Maintenance(ctx, c)
			if e != nil {
				if ctx.Err() == nil {
					fail(e)
				}
				return
			}
			if status.Generation != job.Generation {
				fail(fmt.Errorf("maintenance slot changed unexpectedly"))
				return
			}
			if time.Since(scheduled) > 10*time.Second {
				fail(fmt.Errorf("maintenance job %d exceeded 10s age", i))
				return
			}
			if status.Complete {
				mu.Lock()
				removedData, addedDeletes := current.Result.RemovedDataFiles, current.Result.AddedDeleteFiles
				mu.Unlock()
				p.Lock()
				p.done++
				if !status.Result.Noop {
					if kind == "data" && removedData > 0 {
						p.dataCommits++
					} else if kind == "bucket-manifests" {
						p.manifestCommits++
					} else if addedDeletes > 0 {
						p.deleteCommits++
					}
				}
				p.Unlock()
				break
			}
			if workloadWait(ctx, time.Now().Add(20*time.Millisecond)) != nil {
				return
			}
		}
	}
}
