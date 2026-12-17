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
	"testing"
)

// Longer, opt-in finite runs. Explicit phase checkpoints are not a production
// policy. Rebuilds are candidates only, never replacements of the source.
func TestDiskSteadyStateAndRebuild(t *testing.T) {
	if os.Getenv("JSON_STORAGE_DISK_STEADY") != "1" {
		t.Skip("set JSON_STORAGE_DISK_STEADY=1")
	}
	for _, blobBytes := range []int{256, 4096} {
		t.Run(fmt.Sprint(blobBytes), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			path := filepath.Join(dir, "source.duckdb")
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
			cfg := MaintenanceConfig{Destination: filepath.Join(dir, "batches"), HistoryRetention: 0, MinBatches: 2, MaxBatches: 32, MaxRows: 1000, MaxBytes: 64 << 20}
			measure := func(phase string, cycle int) {
				t.Helper()
				st, err := s.Status(ctx)
				if err != nil {
					t.Fatal(err)
				}
				rows, err := s.db.Query("SELECT table_name FROM duckdb_tables() WHERE database_name=current_database() AND schema_name='main' AND NOT temporary ORDER BY table_name")
				if err != nil {
					t.Fatal(err)
				}
				var names []string
				for rows.Next() {
					var n string
					if err = rows.Scan(&n); err != nil {
						t.Fatal(err)
					}
					names = append(names, n)
				}
				err = rows.Err()
				rows.Close()
				if err != nil {
					t.Fatal(err)
				}
				counts := map[string]int64{}
				for _, n := range names {
					var count int64
					if err = s.db.QueryRow("SELECT count(*) FROM " + identifier(n)).Scan(&count); err != nil {
						t.Fatal(err)
					}
					counts[n] = count
				}
				var used, free int64
				var version string
				if err = s.db.QueryRow("SELECT used_blocks,free_blocks FROM pragma_database_size()").Scan(&used, &free); err != nil {
					t.Fatal(err)
				}
				if err = s.db.QueryRow("SELECT version()").Scan(&version); err != nil {
					t.Fatal(err)
				}
				row := map[string]any{"phase": phase, "cycle": cycle, "blob_bytes": blobBytes, "records": 128, "goos": runtime.GOOS, "goarch": runtime.GOARCH, "go_version": runtime.Version(), "duckdb_version": version, "database_bytes": st.Disk.DatabaseFileBytes, "allocated_bytes": st.Disk.DatabaseAllocatedBytes, "wal_bytes": st.Disk.WALFileBytes, "resident_payload_bytes": st.PayloadBudget.UsedBytes, "used_blocks": used, "free_blocks": free, "table_rows": counts}
				body, _ := json.Marshal(row)
				t.Log("DISK_STEADY " + string(body))
			}
			var last []Input
			for cycle := 1; cycle <= 12; cycle++ {
				rng := rand.New(rand.NewSource(int64(100 + cycle)))
				last = nil
				for i := 0; i < 128; i++ {
					raw := make([]byte, blobBytes*3/4)
					rng.Read(raw)
					blob := base64.StdEncoding.EncodeToString(raw)
					// Correlated A/User + B/Admin pairs must never match A/Admin.
					body := fmt.Sprintf(`{"blob":%q,"cycle":%d,"n":%d,"exact":0.123456789123456781,"items":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}`, blob, cycle, i)
					last = append(last, Input{RecordID: fmt.Sprint(i), Data: json.RawMessage(body)})
				}
				if _, err = s.Write(ctx, "t", last, false, ""); err != nil {
					t.Fatal(err)
				}
				archive(t, s, cfg)
				evict(t, s)
				if cycle > 1 {
					if err = s.Maintain(ctx, cfg); err != nil {
						t.Fatal(err)
					}
				}
				if _, err = s.db.Exec("CHECKPOINT"); err != nil {
					t.Fatal(err)
				}
				checkPayloadBudget(t, s, 0)
				countPlan(t, s, planCount(nil), 128)
				measure("checkpoint", cycle)
				if cycle%4 == 0 {
					if err = s.Close(); err != nil {
						t.Fatal(err)
					}
					s = nil
					s, err = OpenWithOptions(ctx, path, opts)
					if err != nil {
						t.Fatal(err)
					}
					measure("reopened", cycle)
				}
			}
			if err = s.Close(); err != nil {
				t.Fatal(err)
			}
			s = nil
			copy, err := RebuildCatalogCopy(ctx, path, dir)
			if err != nil {
				t.Fatal(err)
			}
			if !copy.Verified {
				t.Fatal(copy)
			}
			s, err = OpenWithOptions(ctx, copy.Path, opts)
			if err != nil {
				t.Fatal(err)
			}
			measure("rebuilt_copy", 12)
			for _, in := range last {
				got, err := s.Get(ctx, "t", in.RecordID)
				if err != nil {
					t.Fatal(err)
				}
				canonical, _ := CanonicalJSON(in.Data)
				if string(got.Data) != string(canonical) {
					t.Fatal("rebuild changed current payload", in.RecordID)
				}
			}
			countPlan(t, s, numericPlan(t, s, `$["exact"]`, "eq", "0.123456789123456781"), 128)
			f := fieldsByPath(t, s, "t")
			countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: &Predicate{And: []*Predicate{leaf(f[`$["items"][*]["name"]`], "eq", `"A"`), leaf(f[`$["items"][*]["role"]`], "eq", `"Admin"`)}}}}), 0)
			p := planCount(nil)
			p.Aggregate = &Aggregate{Op: "group_array_elements", ArrayFieldID: f[`$["items"]`].FieldID, GroupFieldID: f[`$["items"][*]["role"]`].FieldID}
			groupPlan(t, s, p, map[string]int64{`string:"User"`: 128, `string:"Admin"`: 128})
			// Exercise the rebuilt catalog as an owner with its own fresh pending write.
			put(t, s, "t", "after-rebuild", `{"n":999}`)
			countPlan(t, s, planCount(nil), 129)
		})
	}
}
