package records

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// Opt-in, disposable local archive fixture. No provider calls, bucket credentials,
// sleeps, forced disk exhaustion, or application-volume changes.
func TestDiskGrowthLifecycle(t *testing.T) {
	if os.Getenv("JSON_STORAGE_DISK_GROWTH") != "1" {
		t.Skip("set JSON_STORAGE_DISK_GROWTH=1 for disk-growth measurements")
	}
	for _, compressible := range []bool{true, false} {
		name := "opaque"
		if compressible {
			name = "compressible"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			path := filepath.Join(dir, "catalog.duckdb")
			s, err := OpenWithOptions(ctx, path, OpenOptions{QueryReadMode: "parquet"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if s != nil {
					s.Close()
				}
			}()
			cfg := MaintenanceConfig{Destination: filepath.Join(dir, "batches"), HistoryRetention: 0, MinBatches: 2, MaxBatches: 32, MaxRows: 1000, MaxBytes: 64 << 20}
			measure := func(phase string) {
				t.Helper()
				st, err := s.Status(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var archiveBytes, archiveAllocated int64
				if _, err = os.Stat(cfg.Destination); err == nil {
					err = filepath.WalkDir(cfg.Destination, func(path string, d os.DirEntry, err error) error {
						if err != nil {
							return err
						}
						if d.IsDir() {
							return nil
						}
						info, err := d.Info()
						if err != nil {
							return err
						}
						archiveBytes += info.Size()
						allocated, err := allocatedFileBytes(info)
						archiveAllocated += allocated
						return err
					})
					if err != nil {
						t.Fatal(err)
					}
				}
				var used, free int64
				if err = s.db.QueryRow("SELECT used_blocks,free_blocks FROM pragma_database_size()").Scan(&used, &free); err != nil {
					t.Fatal(err)
				}
				row := map[string]any{"fixture": name, "phase": phase, "goos": runtime.GOOS, "goarch": runtime.GOARCH, "records": 128, "blob_bytes": 4096, "resident_payload_bytes": st.PayloadBudget.UsedBytes, "db_bytes": st.Disk.DatabaseFileBytes, "db_allocated_bytes": st.Disk.DatabaseAllocatedBytes, "wal_bytes": st.Disk.WALFileBytes, "wal_allocated_bytes": st.Disk.WALAllocatedBytes, "archive_bytes": archiveBytes, "archive_allocated_bytes": archiveAllocated, "db_used_blocks": used, "db_free_blocks": free}
				encoded, _ := json.Marshal(row)
				t.Log("DISK_GROWTH " + string(encoded))
			}
			checkpoint := func() {
				t.Helper()
				if _, err := s.db.Exec("CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
			}
			write := func(revision int) {
				t.Helper()
				rng := rand.New(rand.NewSource(int64(42 + revision)))
				var inputs []Input
				for i := 0; i < 128; i++ {
					blob := strings.Repeat("a", 4096)
					if !compressible {
						raw := make([]byte, 3072)
						rng.Read(raw)
						blob = base64.StdEncoding.EncodeToString(raw)
					}
					body, _ := json.Marshal(map[string]any{"blob": blob, "revision": revision, "n": i, "items": []int{1, 2, 3}})
					inputs = append(inputs, Input{RecordID: fmt.Sprint(i), Data: body})
				}
				if _, err := s.Write(ctx, "t", inputs, false, ""); err != nil {
					t.Fatal(err)
				}
			}
			flush := func() { t.Helper(); archive(t, s, cfg) }
			measure("empty")
			write(1)
			measure("ingested")
			checkpoint()
			measure("ingested_checkpoint")
			flush()
			measure("published")
			evict(t, s)
			measure("evicted")
			checkpoint()
			measure("evicted_checkpoint")
			write(2)
			flush()
			evict(t, s)
			measure("replaced_evicted")
			if err = s.Maintain(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			measure("retained")
			checkpoint()
			measure("retained_checkpoint")
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s = nil
			s, err = OpenWithOptions(ctx, path, OpenOptions{QueryReadMode: "parquet"})
			if err != nil {
				t.Fatal(err)
			}
			measure("reopened")
			countPlan(t, s, planCount(nil), 128)
			write(3)
			flush()
			evict(t, s)
			if err = s.Maintain(ctx, cfg); err != nil {
				t.Fatal(err)
			}
			checkpoint()
			measure("second_cycle_checkpoint")
			checkPayloadBudget(t, s, 0)
			countPlan(t, s, planCount(nil), 128)
		})
	}
}
