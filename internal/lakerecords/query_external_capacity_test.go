package lakerecords

// This worker exercises production capture/compilation/execution against the
// retained large source. The host runs ordinary HTTP CRUD alongside it. It does
// not mutate that immutable fixture or claim large-collection write readiness.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/queryspec"
	"jsonstorage/internal/testutil/querywork"
)

const externalCapacityProof = "d1e91c94bd0582905f74a46f6ea4f20a90a512e344999f7f8e8476f4aa534684"

func TestExternalMemoryCapacityWorker(t *testing.T) {
	if os.Getenv("QUERY_EXTERNAL_CAPACITY_WORKER") != "1" {
		t.Skip("explicit isolated capacity worker")
	}
	limit, err := externalMemoryCgroup("memory.max")
	if err != nil || limit != externalMemoryProcessBytes {
		t.Fatal("wrong reader cap", limit, err)
	}
	if swap, err := externalMemoryCgroup("memory.swap.max"); err != nil || swap != 0 {
		t.Fatal("reader swap enabled", swap, err)
	}
	defer func() {
		evidence := map[string]string{}
		for _, name := range []string{"memory.peak", "memory.events", "memory.swap.current", "cpu.stat"} {
			b, err := os.ReadFile("/sys/fs/cgroup/" + name)
			if err != nil {
				t.Error(err)
			}
			evidence[name] = string(b)
		}
		t.Logf("external_capacity_cgroup %s", mustJSON(evidence))
	}()
	window := time.Minute
	if os.Getenv("QUERY_EXTERNAL_SUSTAINED") == "1" {
		window = 18 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), window+2*time.Minute)
	defer cancel()
	f, err := openPreparedDecisionSource(ctx, externalMemoryNamespace, "", externalMemoryNamespace, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.reader.Close()
	dir := t.TempDir()
	opener := func(ctx context.Context) (*sql.DB, error) {
		db, err := completeQueryReaderOpen(ctx)
		if err == nil {
			_, err = db.ExecContext(ctx, "SET threads=1; SET memory_limit='128MiB'; SET max_temp_directory_size='1GiB'; SET temp_directory="+bulkSQLLiteral(dir))
		}
		if err != nil && db != nil {
			db.Close()
		}
		return db, err
	}
	f.reader, err = NewQueryReader(f.admission, f.load, QueryReaderOptions{ProtectCuts: true, UsePublishedFieldContracts: true, Open: opener})
	if err != nil {
		t.Fatal(err)
	}
	// A file barrier lets all processes finish nonexecuting setup before the
	// accounting window starts. The host supplies one common future UTC instant.
	if err := os.WriteFile("/tmp/external-capacity-ready", []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	var start time.Time
	for deadline := time.Now().Add(time.Minute); ; {
		b, err := os.ReadFile("/tmp/external-capacity-start")
		if err == nil {
			err = json.Unmarshal(b, &start)
			if err != nil || !start.After(time.Now()) || time.Until(start) > 5*time.Second {
				t.Fatal("invalid common start", start, err)
			}
			break
		}
		if !os.IsNotExist(err) || time.Now().After(deadline) {
			t.Fatal("start barrier unavailable", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(time.Until(start))
	actual := time.Now()
	t.Logf("external_capacity_started %s", mustJSON(map[string]any{"scheduled": start, "actual": actual, "offset_ms": actual.Sub(start).Milliseconds()}))
	// Measure elapsed time monotonically after the common start. Late setup
	// cannot silently shift or lengthen a worker's offered-load window.
	end := actual.Add(window - actual.Sub(start))
	for turn := 0; time.Now().Before(end); turn++ {
		kind := []string{"sum", "groups"}[turn%2]
		qctx, stop := context.WithTimeout(ctx, 20*time.Second)
		profile := filepath.Join(dir, fmt.Sprintf("query-%d.json", turn))
		qctx, err = WithQueryDiagnostic(qctx, QueryDiagnosticOptions{Timeout: 21 * time.Second, ProfilePath: profile})
		if err != nil {
			stop()
			t.Fatal(err)
		}
		meter := &querywork.Meter{}
		settingsOK := true
		qctx = WithQueryDBObserver(qctx, func(db *sql.DB, purpose string) func() {
			var memory, spill string
			var threads int
			var reuse bool
			e := db.QueryRowContext(qctx, `SELECT current_setting('memory_limit'),current_setting('max_temp_directory_size'),current_setting('threads'),current_setting('httpfs_connection_caching')`).Scan(&memory, &spill, &threads, &reuse)
			if e != nil || memory != "128.0 MiB" || spill != "1.0 GiB" || threads != 1 || !reuse {
				settingsOK = false
				stop()
			}
			return meter.Connection(db, purpose)
		})
		began := time.Now()
		cut, captureErr := f.reader.Capture(qctx, "tenant", []string{"assets", "people", "teams"}, nil)
		proof := ""
		var out QueryResult
		runErr := captureErr
		if runErr == nil {
			proof, runErr = f.sourceProof(cut)
			if runErr == nil && proof != externalCapacityProof {
				runErr = ErrEvidence
			}
			if runErr == nil {
				catalog, plan, e := completeQueryCatalogPlan(kind)
				runErr = e
				if e == nil {
					out, runErr = f.reader.Execute(qctx, cut, catalog, plan, QueryLimits{Rows: 100, Bytes: 1 << 20})
				}
			}
			if e := f.reader.ReleaseCut(ctx, cut); runErr == nil {
				runErr = e
			}
		}
		finished := time.Now()
		stop()
		checkErr := decisionCheck(queryspec.Output{Count: out.Count, Sum: out.Sum, Groups: out.Groups}, externalMemoryCopies, kind == "groups")
		var stats struct {
			Spill int64 `json:"system_peak_temp_dir_size"`
		}
		b, profileErr := os.ReadFile(profile)
		if profileErr == nil {
			profileErr = json.Unmarshal(b, &stats)
		}
		_ = os.Remove(profile)
		peak, peakErr := externalMemoryCgroup("memory.peak")
		work, workErr := meter.Take(ctx, "")
		exact := runErr == nil && checkErr == nil
		valid := settingsOK && peakErr == nil && peak <= limit && workErr == nil && profileErr == nil
		t.Logf("external_capacity_query %s", mustJSON(map[string]any{"kind": kind, "proof": proof, "started_ms": began.Sub(actual).Milliseconds(), "finished_ms": finished.Sub(actual).Milliseconds(), "seconds": finished.Sub(began).Seconds(), "exact": exact, "complete": out.Complete, "strategy": out.Strategy, "memory_peak_bytes": peak, "spill_bytes": stats.Spill, "accounting_complete": valid, "error": preparedDecisionError(runErr), "oracle_error": fmt.Sprint(checkErr), "profile_error": fmt.Sprint(profileErr), "work": work}))
		if !exact || !out.Complete || !valid || finished.Sub(began) >= 20*time.Second {
			t.Fatal("large capacity query rejected")
		}
	}
}
