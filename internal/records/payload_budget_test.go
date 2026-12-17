package records

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func budgetStore(t *testing.T, limit int64) *Store {
	t.Helper()
	s, err := OpenWithOptions(context.Background(), filepath.Join(t.TempDir(), "catalog.duckdb"), OpenOptions{QueryReadMode: "parquet", MaxResidentPayloadBytes: limit})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func checkPayloadBudget(t *testing.T, s *Store, want int64) {
	t.Helper()
	out, err := s.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var actual, contributions int64
	if err = s.db.QueryRow(`SELECT coalesce(sum(CASE WHEN NOT deleted AND data IS NOT NULL THEN octet_length(encode(data)) ELSE 0 END),0),coalesce(sum(resident_payload_bytes),0) FROM revisions`).Scan(&actual, &contributions); err != nil {
		t.Fatal(err)
	}
	if actual != want || contributions != want || out.PayloadBudget.UsedBytes != want {
		t.Fatalf("budget=%+v raw=%d contributions=%d want=%d", out.PayloadBudget, actual, contributions, want)
	}
}

func TestPayloadBudgetBoundaryReplayAndAtomicBatch(t *testing.T) {
	s := budgetStore(t, 4)
	ctx := context.Background()
	in := []Input{{RecordID: "r", Data: json.RawMessage(`null`)}}
	first, err := s.Write(ctx, "t", in, false, "key")
	if err != nil {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 4)
	if replay, err := s.Write(ctx, "t", in, false, "key"); err != nil || replay.Results[0] != first.Results[0] {
		t.Fatal(replay, err)
	}
	if unchanged := put(t, s, "t", "r", "null"); unchanged.Status != "unchanged" {
		t.Fatal(unchanged)
	}
	_, err = s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`0`)}}, false, "")
	assertCode(t, err, "storage_backpressure")
	_, err = s.Write(ctx, "t", []Input{{RecordID: "r", Data: json.RawMessage(`0`)}}, false, "")
	assertCode(t, err, "storage_backpressure") // Replacement retains old history.
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, "delete"); err != nil {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 4) // Tombstone does not free historical payload yet.
	cfg := maintenanceConfig(t)
	archive(t, s, cfg)
	checkPayloadBudget(t, s, 4) // Publication alone is not local removal.
	evict(t, s)
	checkPayloadBudget(t, s, 0)
	batch := []Input{{RecordID: "a", Data: json.RawMessage(`{}`)}, {RecordID: "b", Data: json.RawMessage(`null`)}}
	_, err = s.Write(ctx, "other", batch, false, "retry-batch")
	assertCode(t, err, "storage_backpressure")
	var e *Error
	if !errors.As(err, &e) || e.Index == nil || *e.Index != 1 {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 0)
	var tenants, requests int
	if err = s.db.QueryRow("SELECT (SELECT count(*) FROM tenants WHERE tenant_id='other'),(SELECT count(*) FROM requests WHERE tenant_id='other')").Scan(&tenants, &requests); err != nil || tenants != 0 || requests != 0 {
		t.Fatal("rejected batch left state", tenants, requests, err)
	}
	// The failed idempotency key is not consumed; a corrected whole batch fits.
	batch[1].Data = json.RawMessage(`[]`)
	if _, err = s.Write(ctx, "other", batch, false, "retry-batch"); err != nil {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 4)
}

func TestPayloadBudgetRetentionAndFailedEviction(t *testing.T) {
	s := budgetStore(t, 14)
	ctx := context.Background()
	cfg := maintenanceConfig(t)
	put(t, s, "t", "r", `{"n":1}`)
	first := archive(t, s, cfg)
	put(t, s, "t", "r", `{"n":2}`)
	archive(t, s, cfg)
	checkPayloadBudget(t, s, 14)
	path := strings.TrimSuffix(first.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	// Select the missing batch first regardless of random batch IDs.
	s.evictionCursor = ""
	var second string
	if err := s.db.QueryRow("SELECT batch_id FROM flush_batches WHERE batch_id!=?", first.BatchID).Scan(&second); err != nil {
		t.Fatal(err)
	}
	s.evictionCursor = second
	if err := s.EvictPublished(ctx); err == nil {
		t.Fatal("missing archive evicted")
	}
	checkPayloadBudget(t, s, 14)
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	cfg.HistoryRetention = 0
	if err := s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 7) // Resident expired history returns capacity.
	evict(t, s)
	checkPayloadBudget(t, s, 0)
	evict(t, s)
	checkPayloadBudget(t, s, 0) // Retry cannot release twice.
	put(t, s, "t", "r", `{"n":3}`)
	archive(t, s, cfg)
	if err := s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	checkPayloadBudget(t, s, 7) // Already-cold expired history returns zero.
}

func TestPayloadBudgetEvictionRollback(t *testing.T) {
	s := budgetStore(t, 2)
	put(t, s, "t", "r", `{}`)
	archive(t, s, maintenanceConfig(t))
	if _, err := s.db.Exec("CREATE INDEX eviction_failure ON revisions ((CAST(CASE WHEN data IS NULL THEN 'bad' ELSE '1' END AS INTEGER)))"); err != nil {
		t.Fatal(err)
	}
	if err := s.EvictPublished(context.Background()); err == nil {
		t.Fatal("injected failure did not happen")
	}
	checkPayloadBudget(t, s, 2) // Counter release and heads UPDATE both rolled back.
	if _, err := s.db.Exec("DROP INDEX eviction_failure"); err != nil {
		t.Fatal(err)
	}
	evict(t, s)
	checkPayloadBudget(t, s, 0)
}

func TestPayloadBudgetMigrationRestartAndLowerLimit(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	opts := OpenOptions{QueryReadMode: "parquet"}
	s, err := OpenWithOptions(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if s != nil {
			s.Close()
		}
	}()
	put(t, s, "t", "cold", `null`)
	archive(t, s, maintenanceConfig(t))
	evict(t, s)
	put(t, s, "t", "hot", `"é"`) // UTF-8 canonical bytes, not rune count.
	if _, err = s.db.Exec("DROP TABLE payload_budget; ALTER TABLE revisions DROP COLUMN resident_payload_bytes"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = nil
	opts.MaxResidentPayloadBytes = 3 // Existing four bytes exceed the new limit.
	for i := 0; i < 2; i++ {
		s, err = OpenWithOptions(ctx, path, opts)
		if err != nil {
			t.Fatal(err)
		}
		checkPayloadBudget(t, s, 4)
		st, err := s.Status(ctx)
		if err != nil || !st.PayloadBudget.AtCapacity || st.PayloadBudget.RemainingBytes != 0 {
			t.Fatal(st, err)
		}
		put(t, s, "t", "hot", `"é"`) // No-op is admitted above a lowered limit.
		_, err = s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`0`)}}, false, "")
		assertCode(t, err, "storage_backpressure")
		s.Close()
		s = nil
	}
}

func TestPayloadBudgetConcurrentWritersAndCounterFailures(t *testing.T) {
	s := budgetStore(t, 10)
	var wg sync.WaitGroup
	results := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := s.Write(context.Background(), "t", []Input{{RecordID: fmt.Sprint(i), Data: json.RawMessage(`0`)}}, false, "")
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)
	accepted := 0
	for err := range results {
		if err == nil {
			accepted++
		} else {
			assertCode(t, err, "storage_backpressure")
		}
	}
	if accepted != 10 {
		t.Fatal(accepted)
	}
	checkPayloadBudget(t, s, 10)
	ctx := context.Background()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	assertCode(t, changePayloadBudget(ctx, tx, -11, 0), "payload_accounting_invalid")
	assertCode(t, changePayloadBudget(ctx, tx, math.MaxInt64, 0), "payload_accounting_invalid")
	assertCode(t, changePayloadBudget(ctx, tx, math.MinInt64, 0), "payload_accounting_invalid")
	tx.Rollback()
	checkPayloadBudget(t, s, 10)
	if _, err = s.db.Exec("DELETE FROM payload_budget"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Write(ctx, "t", []Input{{RecordID: "new", Data: json.RawMessage(`0`)}}, false, "")
	assertCode(t, err, "payload_accounting_invalid")
}
