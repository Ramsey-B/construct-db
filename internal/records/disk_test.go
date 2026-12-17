package records

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func fakeSpace(s *Store, available uint64, err error) {
	s.diskMinFreeBytes = 100
	s.diskProbe = func(string) (diskSample, error) { return diskSample{Available: available, Total: 1000}, err }
}

func TestDiskGuardRecordMutationsAndRecovery(t *testing.T) {
	s := budgetStore(t, 100)
	ctx := context.Background()
	in := []Input{{RecordID: "r", Data: json.RawMessage(`{"n":1}`)}}
	fakeSpace(s, 100, nil) // Equality is admitted; below the watermark is not.
	first, err := s.Write(ctx, "t", in, false, "key")
	if err != nil {
		t.Fatal(err)
	}
	fakeSpace(s, 99, nil)
	if replay, err := s.Write(ctx, "t", in, false, "key"); err != nil || replay.Results[0] != first.Results[0] {
		t.Fatal(replay, err)
	}
	_, err = s.Write(ctx, "t", in, false, "") // Even an unchanged observation updates timestamps.
	assertCode(t, err, "disk_pressure")
	_, err = s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, "delete")
	assertCode(t, err, "disk_pressure")
	_, err = s.Write(ctx, "other", []Input{{RecordID: "new", Data: json.RawMessage(`{}`)}}, false, "new")
	assertCode(t, err, "disk_pressure")
	checkPayloadBudget(t, s, 7)
	countPlan(t, s, planCount(nil), 1)
	if _, err = s.Get(ctx, "t", "r"); err != nil {
		t.Fatal(err)
	}
	// Recovery workers are deliberately not gated by the foreground watermark.
	archive(t, s, maintenanceConfig(t))
	evict(t, s)
	checkPayloadBudget(t, s, 0)
	st, err := s.Status(ctx)
	if err != nil || !st.Disk.BelowMinimum || st.Disk.AvailableBytes == nil || *st.Disk.AvailableBytes != 99 {
		t.Fatal(st.Disk, err)
	}
	fakeSpace(s, 200, nil)
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "r"}}, true, "delete"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(ctx, "t", "r")
	assertCode(t, err, "not_found")
}

func TestDiskGuardPrecommitRollback(t *testing.T) {
	s := budgetStore(t, 100)
	calls := 0
	s.diskMinFreeBytes = 100
	s.diskProbe = func(string) (diskSample, error) {
		calls++
		if calls == 1 {
			return diskSample{Available: 100}, nil
		}
		return diskSample{Available: 99}, nil
	}
	_, err := s.Write(context.Background(), "t", []Input{{RecordID: "a", Data: json.RawMessage(`{}`)}, {RecordID: "b", Data: json.RawMessage(`[]`)}}, false, "batch")
	assertCode(t, err, "disk_pressure")
	checkPayloadBudget(t, s, 0)
	var count int
	if err = s.db.QueryRow("SELECT (SELECT count(*) FROM heads)+(SELECT count(*) FROM requests)+(SELECT count(*) FROM tenants)+(SELECT count(*) FROM record_profiles)").Scan(&count); err != nil || count != 0 {
		t.Fatal("precommit rejection leaked state", count, err)
	}
	fakeSpace(s, 100, nil)
	if _, err = s.Write(context.Background(), "t", []Input{{RecordID: "a", Data: json.RawMessage(`{}`)}}, false, "batch"); err != nil {
		t.Fatal(err)
	}
}

func TestDiskGuardCatalogAndOptionalOptimizer(t *testing.T) {
	s := budgetStore(t, 100)
	ctx := context.Background()
	put(t, s, "t", "r", `{"n":1}`)
	zero := int64(0)
	scope := ScopeWrite{CatalogMutation: CatalogMutation{TenantID: "t", ExpectedRevision: &zero, IdempotencyKey: "scope"}, Selector: Scope{Collections: []string{"items"}}}
	first, err := s.PutCatalogScope(ctx, "scope", scope)
	if err != nil {
		t.Fatal(err)
	}
	enableOptimizer(t, s)
	fakeSpace(s, 99, nil)
	if _, err = s.PutCatalogScope(ctx, "scope", scope); err != nil {
		t.Fatal("exact metadata replay must remain available", err)
	}
	scope.IdempotencyKey = "new"
	_, err = s.PutCatalogScope(ctx, "new", scope)
	assertCode(t, err, "disk_pressure")
	_, err = s.DeleteCatalogMetadata(ctx, "scope", "scope", CatalogMutation{TenantID: "t", ExpectedRevision: &first.Entry.Revision})
	assertCode(t, err, "disk_pressure")
	countPlan(t, s, planCount(nil), 1) // Successful read; telemetry skipped.
	st, err := s.Status(ctx)
	if err != nil || st.Optimizer.Queries != 0 || st.Optimizer.LastError == "" {
		t.Fatal(st.Optimizer, err)
	}
	assertCode(t, s.Optimize(ctx), "disk_pressure")
	fakeSpace(s, 100, nil)
	countPlan(t, s, planCount(nil), 1)
	st, err = s.Status(ctx)
	if err != nil || st.Optimizer.Queries != 1 {
		t.Fatal(st.Optimizer, err)
	}
	// A drop between catalog admission and commit rolls back its version/ledger.
	calls := 0
	s.diskProbe = func(string) (diskSample, error) {
		calls++
		if calls == 1 {
			return diskSample{Available: 100}, nil
		}
		return diskSample{Available: 0}, nil
	}
	_, err = s.PutCatalogScope(ctx, "new", scope)
	assertCode(t, err, "disk_pressure")
	var count int
	if err = s.db.QueryRow("SELECT count(*) FROM catalog_metadata WHERE id='new'").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestDiskProbeFailureAndDisabledGuard(t *testing.T) {
	s := budgetStore(t, 100)
	fakeSpace(s, 0, errors.New("private path must not be exposed"))
	_, err := s.Write(context.Background(), "t", []Input{{RecordID: "r", Data: json.RawMessage(`{}`)}}, false, "")
	assertCode(t, err, "disk_space_unavailable")
	st, err := s.Status(context.Background())
	if err != nil || st.Disk.SampleError == "" || st.Disk.AvailableBytes != nil || st.Disk.BelowMinimum {
		t.Fatal(st.Disk, err)
	}
	s.diskMinFreeBytes = 0
	put(t, s, "t", "r", `{}`)
	s.diskProbe = nil
	st, err = s.Status(context.Background())
	if err != nil || st.Disk.SampleError != "" || st.Disk.AvailableBytes == nil || st.Disk.DatabaseAllocatedBytes == nil {
		t.Fatal(st.Disk, err)
	}
}

func TestDiskGuardStartupAndFileMeasurements(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalog.duckdb")
	s, err := OpenWithOptions(ctx, path, OpenOptions{DiskMinFreeBytes: math.MaxInt64})
	assertCode(t, err, "disk_pressure")
	if s != nil {
		s.Close()
		t.Fatal("low-space startup admitted")
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("startup created database despite insufficient headroom", err)
	}
	for _, opts := range []OpenOptions{{DiskMinFreeBytes: -1}, {DiskMinFreeBytes: 1}} {
		if s, err = OpenWithOptions(ctx, "", opts); err == nil {
			s.Close()
			t.Fatal("invalid/in-memory watermark accepted")
		}
	}
	s, err = OpenWithOptions(ctx, path, OpenOptions{DiskMinFreeBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	put(t, s, "t", "r", `{"n":1}`)
	st, err := s.Status(ctx)
	info, statErr := os.Stat(path)
	if err != nil || statErr != nil || st.Disk.DatabaseFileBytes == nil || *st.Disk.DatabaseFileBytes != info.Size() || st.Disk.SampleError != "" {
		t.Fatal(st.Disk, err, statErr)
	}
}
