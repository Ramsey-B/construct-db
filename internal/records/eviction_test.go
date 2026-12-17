package records

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func residency(t *testing.T, s *Store) PayloadResidencyStatus {
	t.Helper()
	out, err := s.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return out.PayloadResidency
}

func evict(t *testing.T, s *Store) {
	t.Helper()
	if err := s.EvictPublished(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestPayloadEvictionLifecycle(t *testing.T) {
	ctx := context.Background()
	s := newStore(t)
	cfg := maintenanceConfig(t)
	raw := `{"n":0.123456789123456781,"items":[{"name":"A","role":"User"},{"name":"B","role":"Admin"}]}`
	put(t, s, "t", "r", `{"old":true}`)
	put(t, s, "t", "r", raw)
	put(t, s, "t", "json-null", "null")
	put(t, s, "t", "gone", `{}`)
	if _, err := s.Write(ctx, "t", []Input{{RecordID: "gone"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	archive(t, s, cfg)
	put(t, s, "t", "pending", `{"n":2}`)
	put(t, s, "other", "r", `{"foreign":true}`)
	before, err := s.Get(ctx, "t", "r")
	if err != nil {
		t.Fatal(err)
	}
	cat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	assertCode(t, s.EvictPublished(ctx), "invalid_request")
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	evict(t, s)
	st := residency(t, s)
	if st.ArchivedHeads != 2 || st.ArchivedRevisions != 4 || st.ResidentHeads != 3 || st.ResidentRevisions != 3 || st.ArchivedRevisionBytes <= 0 || st.LastError != "" {
		t.Fatal(st)
	}
	after, err := s.Get(ctx, "t", "r")
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("eviction changed record or versions", before, after, err)
	}
	afterCat, err := s.SearchFields(ctx, CatalogRequest{TenantID: "t"})
	if err != nil || !reflect.DeepEqual(cat, afterCat) {
		t.Fatal("eviction changed field catalog", err)
	}
	null, err := s.Get(ctx, "t", "json-null")
	if err != nil || string(null.Data) != "null" {
		t.Fatal("JSON null confused with nonresident marker", null, err)
	}
	countPlan(t, s, numericPlan(t, s, `$["n"]`, "eq", "0.123456789123456781"), 1)
	f := fieldsByPath(t, s, "t")
	countPlan(t, s, planCount(&Predicate{ArrayAny: &ArrayPredicate{ArrayFieldID: f[`$["items"]`].FieldID, Where: &Predicate{And: []*Predicate{
		leaf(f[`$["items"][*]["name"]`], "eq", `"A"`), leaf(f[`$["items"][*]["role"]`], "eq", `"Admin"`),
	}}}}), 0)
	assertCode(t, s.SetQueryReadMode("heads"), "archive_mismatch")
	if s.queryReadMode != "parquet" {
		t.Fatal("failed mode change took effect")
	}
	evict(t, s) // No remaining eligible copies; idempotent.
	if got := residency(t, s); got != st {
		t.Fatal("retry changed residency", got, st)
	}
	unchanged := put(t, s, "t", "r", raw)
	if unchanged.Status != "unchanged" || unchanged.Revision != 2 || residency(t, s).ArchivedHeads != 2 {
		t.Fatal("unchanged ingest rehydrated or created revision", unchanged)
	}
	replaced := put(t, s, "t", "r", `{"replacement":true}`)
	if replaced.Revision != 3 || residency(t, s).ArchivedHeads != 1 {
		t.Fatal("replacement did not become a resident overlay", replaced)
	}
	r, err := s.Get(ctx, "t", "r")
	if err != nil || string(r.Data) != `{"replacement":true}` {
		t.Fatal(r, err)
	}
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "json-null"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(ctx, "t", "json-null")
	assertCode(t, err, "not_found")
	resurrected := put(t, s, "t", "json-null", `{"back":true}`)
	if resurrected.Revision != 3 {
		t.Fatal(resurrected)
	}
	// The first batch's historical payloads stay cold through compaction; new
	// pending revisions remain local until their own verified publication.
	archive(t, s, cfg)
	evict(t, s)
	if err = s.Maintain(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	countPlan(t, s, planCount(nil), 3)
	if _, err = s.Get(ctx, "t", "r"); err != nil {
		t.Fatal(err)
	}
}

func TestPayloadEvictionFailureAndRetry(t *testing.T) {
	for _, mode := range []string{"missing-parquet", "missing-raw", "corrupt-parquet", "corrupt-raw", "head-mismatch", "oversized", "transaction-failure"} {
		t.Run(mode, func(t *testing.T) {
			s := newStore(t)
			if err := s.SetQueryReadMode("parquet"); err != nil {
				t.Fatal(err)
			}
			cfg := maintenanceConfig(t)
			put(t, s, "t", "r", `{"n":1}`)
			batch := archive(t, s, cfg)
			dest := strings.TrimSuffix(batch.Manifest, ".manifest.json")
			before := residency(t, s)
			restore := func() {}
			switch mode {
			case "missing-parquet", "missing-raw":
				ext := ".parquet"
				if mode == "missing-raw" {
					ext = ".jsonl.zst"
				}
				if err := os.Rename(dest+ext, dest+ext+".saved"); err != nil {
					t.Fatal(err)
				}
				restore = func() {
					if err := os.Rename(dest+ext+".saved", dest+ext); err != nil {
						t.Fatal(err)
					}
				}
			case "corrupt-parquet", "corrupt-raw":
				ext := ".parquet"
				if mode == "corrupt-raw" {
					ext = ".jsonl.zst"
				}
				if err := os.Rename(dest+ext, dest+ext+".saved"); err != nil {
					t.Fatal(err)
				}
				query := "COPY (SELECT * REPLACE (CAST('null' AS JSON) AS data) FROM read_parquet(" + literal(dest+ext+".saved") + ")) TO " + literal(dest+ext) + " (FORMAT PARQUET)"
				if mode == "corrupt-raw" {
					query = "COPY (SELECT 'wrong' AS data_json) TO " + literal(dest+ext) + " (FORMAT JSON, ARRAY false, COMPRESSION ZSTD)"
				}
				if _, err := s.db.Exec(query); err != nil {
					t.Fatal(err)
				}
				restore = func() {
					if err := os.Rename(dest+ext+".saved", dest+ext); err != nil {
						t.Fatal(err)
					}
				}
			case "head-mismatch":
				if _, err := s.db.Exec("UPDATE heads SET metadata='{} ' WHERE record_id='r'"); err != nil {
					t.Fatal(err)
				}
				restore = func() {
					if _, err := s.db.Exec("UPDATE heads SET metadata='{}' WHERE record_id='r'"); err != nil {
						t.Fatal(err)
					}
				}
			case "oversized":
				if _, err := s.db.Exec("UPDATE archive_sizes SET payload_bytes=?", maxWorkerArchiveBytes+1); err != nil {
					t.Fatal(err)
				}
				restore = func() {
					if _, err := s.db.Exec("UPDATE archive_sizes SET payload_bytes=7"); err != nil {
						t.Fatal(err)
					}
				}
			case "transaction-failure":
				// Inject an error in the second UPDATE, after heads were cleared.
				// The entire eviction transaction must roll back, including heads.
				if _, err := s.db.Exec("CREATE INDEX eviction_failure ON revisions ((CAST(CASE WHEN data IS NULL THEN 'injected eviction failure' ELSE '1' END AS INTEGER)))"); err != nil {
					t.Fatal(err)
				}
				restore = func() {
					if _, err := s.db.Exec("DROP INDEX eviction_failure"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := s.EvictPublished(context.Background()); err == nil {
				t.Fatal("unsafe eviction succeeded")
			}
			after := residency(t, s)
			if after.ArchivedHeads != 0 || after.ArchivedRevisions != 0 || after.ResidentRevisionBytes != before.ResidentRevisionBytes || after.LastError == "" {
				t.Fatal("failed verification/transaction discarded local copies", after)
			}
			restore()
			evict(t, s)
			if after = residency(t, s); after.ArchivedHeads != 1 || after.ArchivedRevisions != 1 || after.LastError != "" {
				t.Fatal(after)
			}
			countPlan(t, s, planCount(nil), 1)
		})
	}
}

func TestPayloadEvictionRestartAndRebuild(t *testing.T) {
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
	put(t, s, "t", "r", `{"n":0.123456789123456781,"items":[1,null,2]}`)
	archive(t, s, maintenanceConfig(t))
	evict(t, s)
	put(t, s, "t", "pending", `{"items":[3]}`)
	if _, err = s.db.Exec("UPDATE record_profiles SET numbers=NULL,query_costs=NULL"); err != nil {
		t.Fatal(err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	s = nil
	rejected, err := Open(path)
	assertCode(t, err, "archive_mismatch")
	if rejected != nil {
		rejected.Close()
		t.Fatal("heads-only startup admitted cold records")
	}
	s, err = OpenWithOptions(ctx, path, opts)
	if err != nil {
		t.Fatal(err)
	}
	countPlan(t, s, numericPlan(t, s, `$["n"]`, "eq", "0.123456789123456781"), 1)
	f := fieldsByPath(t, s, "t")[`$["items"]`]
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: f.FieldID}
	countPlan(t, s, p, 4)
	if st := residency(t, s); st.ArchivedHeads != 1 || st.ArchivedRevisions != 1 || st.ResidentHeads != 1 {
		t.Fatal("restart rehydrated or lost payloads", st)
	}
}

func TestPayloadEvictionProtectsStagedAndHonorsAdmission(t *testing.T) {
	s := newStore(t)
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `{"n":1}`)
	batch := archive(t, s, maintenanceConfig(t))
	if _, err := s.db.Exec("UPDATE flush_batches SET state='staged' WHERE batch_id=?", batch.BatchID); err != nil {
		t.Fatal(err)
	}
	evict(t, s)
	if st := residency(t, s); st.ArchivedRevisions != 0 || st.ArchivedHeads != 0 {
		t.Fatal(st)
	}
	s.mu.Lock()
	err := s.EvictPublished(context.Background())
	s.mu.Unlock()
	if !errors.Is(err, ErrBackgroundDeferred) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = s.EvictPublished(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err = s.db.Exec("UPDATE flush_batches SET state='published' WHERE batch_id=?", batch.BatchID); err != nil {
		t.Fatal(err)
	}
	evict(t, s)
}

func TestNonresidentOverlayFailsClosed(t *testing.T) {
	s := newStore(t)
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "r", `{"n":1}`)
	if _, err := s.db.Exec("UPDATE heads SET data=NULL; UPDATE revisions SET data=NULL"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(context.Background(), "t", "r")
	assertCode(t, err, "archive_mismatch")
	_, err = s.ExecuteQuery(context.Background(), planCount(nil))
	assertCode(t, err, "archive_mismatch")
	_, err = s.Flush(context.Background(), ExportConfig{Destination: filepath.Join(t.TempDir(), "batches"), MaxRows: 100, MaxBytes: 1 << 20})
	assertCode(t, err, "archive_mismatch")
	assertCode(t, s.initPayloadResidency(context.Background()), "archive_mismatch")
}

func TestPayloadEvictionFailureDoesNotStarveOtherBatches(t *testing.T) {
	s := newStore(t)
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	cfg := maintenanceConfig(t)
	put(t, s, "t", "broken", `{"n":1}`)
	broken := archive(t, s, cfg)
	put(t, s, "other", "healthy", `{"n":2}`)
	archive(t, s, cfg)
	path := strings.TrimSuffix(broken.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		_ = s.EvictPublished(context.Background())
	}
	if st := residency(t, s); st.ArchivedHeads != 1 || st.ResidentHeads != 1 {
		t.Fatal(st)
	}
	r, err := s.Get(context.Background(), "other", "healthy")
	if err != nil || !json.Valid(r.Data) {
		t.Fatal(r, err)
	}
}

func TestEvictedArchiveLossFailsClosedButAllowsReplacementAndDelete(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if err := s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	put(t, s, "t", "replace", `{"items":[1,2]}`)
	put(t, s, "t", "delete", `{"items":[3]}`)
	batch := archive(t, s, maintenanceConfig(t))
	evict(t, s)
	path := strings.TrimSuffix(batch.Manifest, ".manifest.json") + ".parquet"
	if err := os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Get(ctx, "t", "replace")
	assertCode(t, err, "archive_unavailable")
	_, err = s.ExecuteQuery(ctx, planCount(nil))
	assertCode(t, err, "archive_unavailable")
	put(t, s, "t", "replace", `{"items":[4]}`)
	if _, err = s.Write(ctx, "t", []Input{{RecordID: "delete"}}, true, ""); err != nil {
		t.Fatal(err)
	}
	_, err = s.Get(ctx, "t", "delete")
	assertCode(t, err, "not_found")
	r, err := s.Get(ctx, "t", "replace")
	if err != nil || string(r.Data) != `{"items":[4]}` {
		t.Fatal(r, err)
	}
	countPlan(t, s, planCount(nil), 1)
	p := planCount(nil)
	p.Aggregate = &Aggregate{Op: "element_count", ArrayFieldID: fieldsByPath(t, s, "t")[`$["items"]`].FieldID}
	countPlan(t, s, p, 1) // Lost file is now history-only, never current data.
}
