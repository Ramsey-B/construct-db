package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/xml"
	"errors"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

// A finite repeated-history test, not an age-policy scheduler. Keep one original
// protected cut through three write/compact/expire/reclaim generations. All
// existing selection and snapshot budgets stay unchanged.
func TestLakeCleanupGenerations(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_GENERATIONS") != "1" {
		t.Skip("explicit multi-generation history qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 110*time.Second)
	defer cancel()
	bucket := fmt.Sprintf("cleanup-generations-%d", time.Now().UnixNano())
	code, _, body, err := cleanupS3(ctx, "PUT", "/"+bucket, nil)
	if err != nil || code != 200 {
		t.Fatal(code, string(body), err)
	}
	code, _, body, err = cleanupS3(ctx, "PUT", "/"+bucket+"?versioning=", []byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
	if err != nil || code != 200 {
		t.Fatal(code, string(body), err)
	}
	t.Setenv("LAKE_TEST_BUCKET", bucket)
	warehouse, store, a, c, ids := scopedFixture(t, 0)
	cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
	objectCmd := cleanupObjectCommand(t, warehouse, "http://minio:9000")
	control := queueControl(t)
	reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
	cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	original := batchState(t, warehouse)
	wantOriginal := compactRows(t, warehouse, original)
	engine, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	var totalObjects, totalBytes int64
	var generation int64
	for cycle := 1; cycle <= 3; cycle++ {
		// Separate commits create real replacement history, not fabricated files.
		for i := 1; i <= 4; i++ {
			publishQueue(t, a, newQueueWrite(t, a, c, ids[0][i], fmt.Sprintf(`{"cycle":%d,"row":%d}`, cycle, i)))
		}
		if _, err = a.RequestMaintenance(ctx, c, int64(cycle-1), lakerecords.MaintenanceSpec{Version: 1, Kind: "data", SpecID: 0, Bucket: 0}); err != nil {
			t.Fatal(err)
		}
		if worked, e := a.MaintenanceStep(ctx, cmd); !worked || e != nil {
			t.Fatal(worked, e)
		}
		before := batchState(t, warehouse)
		want := compactRows(t, warehouse, before)
		rows, e := engine.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?) WHERE snapshot_id NOT IN (?,?) ORDER BY snapshot_id LIMIT 16`, before.path, before.snapshot, original.snapshot)
		if e != nil {
			t.Fatal(e)
		}
		var drop []int64
		for rows.Next() {
			var id int64
			if e = rows.Scan(&id); e != nil {
				t.Fatal(e)
			}
			drop = append(drop, id)
		}
		if e = errors.Join(rows.Err(), rows.Close()); e != nil || len(drop) == 0 {
			t.Fatal("history missing", e)
		}
		pauseStart := time.Now()
		r, e := a.ReserveRetention(ctx, c, generation, lakerecords.RetentionOptions{ProtectMutations: true})
		if e != nil {
			t.Fatal(e)
		}
		generation = r.Generation
		j, e := a.PrepareCleanup(ctx, r, lakeQueryLoader(t, warehouse), drop, lakerecords.CleanupOptions{VersionedObjects: true})
		if e != nil {
			t.Fatal(e)
		}
		var selectedBytes int64
		for _, p := range j.Selection.CandidateFiles {
			code, h, _, e := cleanupS3(ctx, "HEAD", cleanupResource(p), nil)
			if e != nil || code != 200 {
				t.Fatal("candidate size", code, e)
			}
			n, e := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
			if e != nil || n <= 0 {
				t.Fatal("candidate bytes", n, e)
			}
			selectedBytes += n
		}
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 2)
		go func() {
			done <- a.RunCleanupObjects(runCtx, objectCmd, 5*time.Millisecond, func(e error) { t.Log("object recovery", e) })
		}()
		go func() {
			done <- a.RunCleanupMetadata(runCtx, cmd, 5*time.Millisecond, func(e error) { t.Log("metadata recovery", e) })
		}()
		var pause time.Duration
		published := false
		write := newQueueWrite(t, a, c, ids[0][10], fmt.Sprintf(`{"during_cleanup":%d}`, cycle))
		for {
			j, e = a.CleanupJob(ctx, c)
			if e != nil {
				stop()
				<-done
				<-done
				t.Fatal(e)
			}
			if j.State == "retained" || j.State == "deleting" || j.State == "settled" {
				if pause == 0 {
					pause = time.Since(pauseStart)
				}
				if !published {
					publishCleanupWrite(t, ctx, a, write)
					published = true
				}
			}
			if j.State == "settled" {
				break
			}
			select {
			case <-ctx.Done():
				stop()
				<-done
				<-done
				t.Fatal(ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
		stop()
		<-done
		<-done
		if j.CompletedObjects != len(j.Objects.Objects) {
			t.Fatal("incomplete settled job", j.CompletedObjects)
		}
		for _, o := range j.Objects.Objects {
			code, _, _, e := cleanupS3(ctx, "HEAD", cleanupResource(o.Path)+"?versionId="+url.QueryEscape(o.VersionID), nil)
			if e != nil || code != 404 {
				t.Fatal("unreclaimed version", code, e)
			}
		}
		assertCompactRows(t, warehouse, original, wantOriginal)
		assertCompactRows(t, warehouse, before, want)
		got, e := store.Get(ctx, write.Key)
		if e != nil || !bytes.Equal(got.Raw, write.Raw) {
			t.Fatal("publication during reclamation", e)
		}
		var slots, uses, gates int
		e = control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM lake_admission.cleanup_jobs WHERE namespace=$1),(SELECT count(*) FROM lake_admission.mutation_uses WHERE namespace=$1),(SELECT count(*) FROM lake_admission.collections WHERE namespace=$1 AND retention_generation IS NOT NULL)`, warehouse).Scan(&slots, &uses, &gates)
		if e != nil || slots != 1 || uses != 0 || gates != 0 {
			t.Fatal("unbounded or stranded control state", slots, uses, gates, e)
		}
		totalObjects += int64(j.CompletedObjects)
		totalBytes += selectedBytes
		var retainedBytes int64
		retainedPaths := cleanupRetainedPaths(t, engine, j)
		for _, p := range retainedPaths {
			code, h, _, e := cleanupS3(ctx, "HEAD", cleanupResource(p), nil)
			if e != nil || code != 200 {
				t.Fatal("retained payload absent", code, e)
			}
			n, e := strconv.ParseInt(h.Get("Content-Length"), 10, 64)
			if e != nil || n <= 0 {
				t.Fatal("retained bytes", e)
			}
			retainedBytes += n
		}
		// Test-only bounded inventory: production reclamation does not list buckets.
		code, _, inventory, e := cleanupS3(ctx, "GET", "/"+bucket+"?versions=&max-keys=1000&prefix="+url.QueryEscape(warehouse+"/"), nil)
		var listing struct {
			IsTruncated bool
			Versions    []struct {
				Key  string
				Size int64
			} `xml:"Version"`
			Markers []struct{ Key string } `xml:"DeleteMarker"`
		}
		if e != nil || code != 200 || xml.Unmarshal(inventory, &listing) != nil || listing.IsTruncated {
			t.Fatal("incomplete footprint inventory", code, e)
		}
		var payloads, metadata, manifests int
		var bucketBytes int64
		for _, v := range listing.Versions {
			bucketBytes += v.Size
			if strings.Contains(v.Key, "/data/") {
				payloads++
			} else if strings.HasSuffix(v.Key, ".avro") {
				manifests++
			} else {
				metadata++
			}
		}
		t.Logf("CLEANUP_GENERATION_RESULT warehouse=%s generation=%d snapshots_removed=%d versions_reclaimed=%d selected_bytes=%d retained_paths=%d retained_bytes=%d bucket_versions=%d payload_versions=%d metadata_versions=%d manifest_versions=%d delete_markers=%d bucket_bytes=%d capture_pause_ms=%d control_slots=1 held_exact=true current_exact=true write=true", warehouse, generation, len(drop), j.CompletedObjects, selectedBytes, len(retainedPaths), retainedBytes, len(listing.Versions), payloads, metadata, manifests, len(listing.Markers), bucketBytes, pause.Milliseconds())
	}
	if totalObjects == 0 || totalBytes == 0 {
		t.Fatal("no physical history reclaimed")
	}
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	t.Logf("CLEANUP_GENERATIONS_RESULT warehouse=%s bucket=%s generations=3 versions_reclaimed=%d bytes_reclaimed=%d original_cut_exact=true control_slots=1", warehouse, bucket, totalObjects, totalBytes)
}

// Independent test-only full closure. Compact production proofs deliberately do
// not materialize it; measurements must not turn "unmaterialized" into zero.
func cleanupRetainedPaths(t *testing.T, db *sql.DB, j lakerecords.CleanupJob) []string {
	t.Helper()
	scans := append([]lakerecords.TableSnapshot(nil), j.Protected...)
	for _, id := range j.Selection.RetainedSnapshots {
		s := j.Selection.Base
		s.SnapshotID = id
		scans = append(scans, s)
	}
	found := map[string]bool{}
	for _, s := range scans {
		if s.SnapshotID == 0 {
			continue
		}
		rows, e := db.Query(`SELECT file_path FROM iceberg_metadata(?,snapshot_from_id:=?) WHERE status!='DELETED'`, s.MetadataLocation, s.SnapshotID)
		if e != nil {
			t.Fatal(e)
		}
		for rows.Next() {
			var p string
			if e = rows.Scan(&p); e != nil {
				t.Fatal(e)
			}
			found[p] = true
		}
		if e = errors.Join(rows.Err(), rows.Close()); e != nil {
			t.Fatal(e)
		}
	}
	var out []string
	for p := range found {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

// Cleanup and publication use short collection locks. Step's documented
// SKIP LOCKED/no-work result is not a failed write: submit ONCE, then let the
// same pending operation claim a turn. Errors still fail; no resubmission,
// changed operation ID, retention release or increased engine budget occurs.
func publishCleanupWrite(t *testing.T, parent context.Context, a *lakerecords.Admission, write lakerecords.Write) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	if _, err := a.Submit(ctx, []lakerecords.Write{write}); err != nil {
		t.Fatal(err)
	}
	for {
		worked, err := a.Step(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if worked {
			r, e := a.Receipt(ctx, write.Key, write.OperationID)
			if e != nil || !r.Complete {
				t.Fatal("cleanup publication receipt", r, e)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("cleanup publication did not claim within five seconds", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func TestLakeCleanupPublicationSkipLocked(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_GENERATIONS") != "1" {
		t.Skip("explicit cleanup/publication scheduling gate")
	}
	ctx := context.Background()
	warehouse, control, _, a, c := queueFixture(t)
	w := newQueueWrite(t, a, c, "pending", `{"one":1}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil {
		t.Fatal(err)
	}
	tx, err := control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var scope string
	if err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 FOR UPDATE`, warehouse).Scan(&scope); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.Step(ctx); worked || e != nil {
		t.Fatal("locked collection not skipped", worked, e)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if worked, e := a.Step(ctx); !worked || e != nil {
		t.Fatal("pending write not resumed", worked, e)
	}
	if r, e := a.Receipt(ctx, w.Key, w.OperationID); e != nil || !r.Complete {
		t.Fatal(r, e)
	}
}
