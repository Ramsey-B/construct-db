package lakecontract

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"jsonstorage/internal/lakerecords"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLakeDeleteConsolidation(t *testing.T) {
	requireHandoff(t)
	if os.Getenv("LAKE_DELETE_CONSOLIDATION") != "1" {
		t.Skip("explicit delete consolidation safety")
	}
	t.Run("lost-response", func(t *testing.T) { deleteConsolidationFault(t, true) })
	t.Run("late-commit", func(t *testing.T) { deleteConsolidationFault(t, false) })
}

func deleteConsolidationFault(t *testing.T, lost bool) {
	// This includes >64 individually published setup writes, not just the
	// maintenance attempt (whose existing 10-second bound is unchanged).
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	warehouse, _, a, c, ids := scopedFixture(t, 1)
	// Consolidation runs only when data selection cannot fit the 64-delete cap.
	for i := 0; i < 72; i++ {
		publishQueue(t, a, newQueueWrite(t, a, c, ids[0][i%16], workloadRaw(i%16, 100+i)))
		if i == 35 {
			// The old eager policy consolidated here, despite data work fitting.
			prior := batchState(t, warehouse)
			rows := compactRows(t, warehouse, prior)
			if _, e := a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data"}); e != nil {
				t.Fatal(e)
			}
			var preferred compactResult
			executor := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(_ lakerecords.MaintenanceJob, b []byte, _ error) {
				if json.Unmarshal(b, &preferred) != nil {
					t.Error("preference result")
				}
			})
			if _, e := a.MaintenanceStep(ctx, executor); e != nil {
				t.Fatal(e)
			}
			if preferred.PlannedDeleteFiles < 32 || preferred.RemovedDataFiles != 2 || preferred.AddedDeleteFiles != 0 {
				t.Fatal("eligible data work not preferred", preferred)
			}
			assertCompactRows(t, warehouse, batchState(t, warehouse), rows)
			assertCompactRows(t, warehouse, prior, rows)
		}
	}
	// As in traffic, bound metadata fanout with the existing manifest action
	// before testing delete pressure. Record every setup action and its I/O.
	for i := 0; i < 3; i++ {
		state := batchState(t, warehouse)
		if compactRun(t, warehouse, state.table, fmt.Sprintf("delete-safety-cluster-%d", i), "-kind", "bucket-manifests").Noop {
			break
		}
	}
	before := batchState(t, warehouse)
	held := compactRows(t, warehouse, before)
	j, e := a.RequestMaintenance(ctx, c, 1, lakerecords.MaintenanceSpec{Version: 1, Kind: "data"})
	if e != nil {
		t.Fatal(e)
	}
	var caught atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	endpoint := catalogProxy(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if !lost && r.Method == "POST" && strings.Contains(r.URL.Path, "/tables/") && caught.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return true
	}, func(r *http.Response) error {
		if lost && r.Request.Method == "POST" && strings.Contains(r.Request.URL.Path, "/tables/") && r.StatusCode == 200 && caught.CompareAndSwap(false, true) {
			r.Body.Close()
			return errors.New("injected lost delete consolidation response")
		}
		return nil
	})
	var measured compactResult
	observe := func(_ lakerecords.MaintenanceJob, b []byte, _ error) {
		if json.Unmarshal(b, &measured) != nil {
			t.Error("missing rewrite IO")
		}
	}
	old := handoffCommand(t, warehouse, endpoint, observe)
	done := make(chan error, 1)
	go func() { _, e := a.MaintenanceStep(ctx, old); done <- e }()
	if lost {
		if e = <-done; e == nil || !caught.Load() {
			t.Fatal("lost outcome not exercised", e, measured)
		}
	} else {
		select {
		case <-entered:
		case e := <-done:
			t.Fatal("failed before commit", e, measured)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	unresolved, e := a.Maintenance(ctx, c)
	if e != nil || unresolved.Complete || unresolved.Generation != j.Generation {
		t.Fatal(unresolved, e)
	}
	first := batchState(t, warehouse)
	clean := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	handoffReady(t, queueControl(t), warehouse)
	if _, e = a.MaintenanceStep(ctx, clean); e != nil {
		t.Fatal("same-job recovery", e)
	}
	committed := batchState(t, warehouse)
	if committed.snapshot == before.snapshot || lost && committed.snapshot != first.snapshot {
		t.Fatal("missing or duplicate commit")
	}
	if !lost {
		unblock()
		if e = <-done; e == nil || !strings.Contains(e.Error(), "snapshot conflict") {
			t.Fatal("late commit not fenced", e)
		}
	}
	assertCompactRows(t, warehouse, before, held)
	assertCompactRows(t, warehouse, committed, held)
	completed, e := a.Maintenance(ctx, c)
	if e != nil || !completed.Complete || completed.Base != unresolved.Base || completed.Result.Snapshot != committed.snapshot {
		t.Fatal(completed, e)
	}
	if batchState(t, warehouse).snapshot != committed.snapshot {
		t.Fatal("replay committed another snapshot")
	}
	wrong := completed
	wrong.Base.Snapshot++
	if _, e = clean.Execute(ctx, wrong); e == nil {
		t.Fatal("wrong-base replay accepted")
	}
	if measured.TotalIO.WriteBytes == 0 {
		t.Fatal("failed rewrite IO lost")
	}
	removed, parseErr := strconv.Atoi(committed.summary["removed-delete-files"])
	if parseErr != nil || removed < 2 || committed.summary["added-delete-files"] != "1" || committed.summary["jsonstorage.maintenance.subaction"] != "position-deletes" {
		// A deliberately lost/failed reply has no success counters; the
		// authoritative committed snapshot is the required recovery evidence.
		t.Fatal("delete-only recovery not exercised", committed.summary)
	}
	// With pressure reduced, a successor must do actual data work, not eagerly
	// consolidate again merely because the whole bucket has many candidates.
	if _, e = a.RequestMaintenance(ctx, c, completed.Generation, lakerecords.MaintenanceSpec{Version: 1, Kind: "data"}); e != nil {
		t.Fatal(e)
	}
	var successor compactResult
	next := handoffCommand(t, warehouse, "http://catalog:8181/catalog", func(_ lakerecords.MaintenanceJob, b []byte, _ error) {
		if json.Unmarshal(b, &successor) != nil {
			t.Error("invalid successor result")
		}
	})
	if _, e = a.MaintenanceStep(ctx, next); e != nil {
		t.Fatal(e)
	}
	if successor.RemovedDataFiles != 2 || successor.AddedDeleteFiles != 0 {
		t.Fatal("data rewrite starved", successor)
	}
	assertCompactRows(t, warehouse, batchState(t, warehouse), held)
	assertCompactRows(t, warehouse, before, held)
	t.Logf("DELETE_CONSOLIDATION_SAFETY warehouse=%s consumed_io=%+v", warehouse, measured.TotalIO)
}
