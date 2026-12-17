package lakecontract

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/lakerecords"
)

func TestLakeCleanupAvroContract(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_MANIFESTS") != "1" {
		t.Skip("explicit manifest paging preflight")
	}
	warehouse, _, _, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "one", `{"value":1}`))
	state := batchState(t, warehouse)
	db, err := recordOpener(warehouse)(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var raw []byte
	if err = db.QueryRow(`SELECT content FROM read_blob(?)`, state.path).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if len(raw) > 2 && raw[0] == 0x1f && raw[1] == 0x8b {
		g, e := gzip.NewReader(bytes.NewReader(raw))
		if e != nil {
			t.Fatal(e)
		}
		raw, e = io.ReadAll(io.LimitReader(g, 8<<20))
		g.Close()
		if e != nil {
			t.Fatal(e)
		}
	}
	var m struct {
		Snapshots []struct {
			ID   int64  `json:"snapshot-id"`
			List string `json:"manifest-list"`
		} `json:"snapshots"`
	}
	if err = json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	var list string
	for _, s := range m.Snapshots {
		if s.ID == state.snapshot {
			list = s.List
		}
	}
	var path string
	var length, content int64
	if err = db.QueryRow(`SELECT manifest_path,manifest_length,content FROM read_avro(?) ORDER BY manifest_path LIMIT 1`, list).Scan(&path, &length, &content); err != nil {
		t.Fatal(err)
	}
	var status, fileContent int64
	var file string
	if err = db.QueryRow(`SELECT status,data_file.file_path,data_file.content FROM read_avro(?) ORDER BY data_file.file_path,status,data_file.content LIMIT 1`, path).Scan(&status, &file, &fileContent); err != nil {
		t.Fatal(err)
	}
	t.Logf("AVRO_CONTRACT manifest_length=%d content=%d status=%d file_content=%d file=%s", length, content, status, fileContent, file)
}

// Metadata/control qualification only: upstream-generated real Avro files, but
// synthetic payload addresses. No expiration or payload deletion is authorized.
func TestLakeCleanupManifestPages(t *testing.T) {
	dir := os.Getenv("LAKE_MANIFEST_FIXTURE_DIR")
	if os.Getenv("LAKE_INTEGRATION") != "1" || dir == "" {
		t.Skip("explicit generated manifest fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	raw, err := os.ReadFile(filepath.Join(dir, "fixture.json"))
	var fixture struct{ Root string }
	if err != nil || json.Unmarshal(raw, &fixture) != nil || !strings.HasPrefix(fixture.Root, "s3://lake-preflight/cleanup-manifest-fixture-") {
		t.Fatal("invalid generated fixture", err)
	}
	put := func(path string, body []byte) {
		t.Helper()
		code, _, old, e := cleanupS3(ctx, "GET", cleanupResource(path), nil)
		if e != nil || code != 404 && (code != 200 || !bytes.Equal(old, body)) {
			t.Fatal("immutable fixture differs", code, e)
		}
		if code == 200 {
			return
		}
		if code, _, _, e = cleanupS3(ctx, "PUT", cleanupResource(path), body); e != nil || code != 200 {
			t.Fatal("fixture upload", code, e)
		}
	}
	for _, name := range []string{"candidate.avro", "candidate-list.avro", "retained.avro", "retained-list.avro"} {
		body, e := os.ReadFile(filepath.Join(dir, name))
		if e != nil {
			t.Fatal(e)
		}
		put(fixture.Root+"metadata/"+name, body)
	}
	warehouse, control, store, a, c := queueFixture(t)
	publishQueue(t, a, newQueueWrite(t, a, c, "seed", `{"value":1}`))
	base, err := lakeQueryLoader(t, warehouse)(ctx, strings.TrimPrefix(batchState(t, warehouse).table, "lake.generic."))
	if err != nil {
		t.Fatal(err)
	}
	base.MetadataLocation = fixture.Root + "metadata/" + warehouse + ".metadata.json"
	base.SnapshotID = 2
	metadata := fmt.Sprintf(`{"format-version":2,"table-uuid":%q,"current-snapshot-id":2,"snapshots":[{"snapshot-id":1,"manifest-list":%q},{"snapshot-id":2,"manifest-list":%q}],"refs":{"main":{"snapshot-id":2,"type":"branch"}}}`, base.TableUUID, fixture.Root+"metadata/candidate-list.avro", fixture.Root+"metadata/retained-list.avro")
	put(base.MetadataLocation, []byte(metadata))
	load := func(context.Context, string) (lakerecords.TableSnapshot, error) { return base, nil }
	r, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	options := lakerecords.CleanupOptions{VersionedObjects: true}
	step := func(a *lakerecords.Admission) (lakerecords.CleanupJob, bool, error) {
		return a.CleanupPlanStep(ctx, r, load, []int64{1}, options)
	}
	started := time.Now()
	if _, ready, e := step(a); e != nil || ready {
		t.Fatal("initialize", ready, e)
	}
	checkpoint := func() (cursor, count, pathBytes, frozenBytes int) {
		t.Helper()
		if e := control.QueryRow(`SELECT cursor,octet_length(frozen) FROM lake_admission.cleanup_plans WHERE namespace=$1`, warehouse).Scan(&cursor, &frozenBytes); e != nil {
			t.Fatal(e)
		}
		if e := control.QueryRow(`SELECT count(*),coalesce(sum(octet_length(path)),0) FROM lake_admission.cleanup_candidates WHERE namespace=$1`, warehouse).Scan(&count, &pathBytes); e != nil {
			t.Fatal(e)
		}
		return
	}
	cfg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*cfg)}
	faultDB := sql.OpenDB(fault)
	defer faultDB.Close()
	faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	fault.armed.Store(19)
	if j, ready, e := step(faultA); !errors.Is(e, errOwnerReply) || ready || j.Selection.Digest != "" {
		t.Fatal("lost checkpoint reply", ready, e)
	}
	previous, count, _, maxFrozen := checkpoint()
	if previous != 8 || count <= 0 || count >= 8192 {
		t.Fatal("page/checkpoint atomicity", previous, count)
	}
	restarted, err := lakerecords.NewAdmission(control, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	maxCount, maxBytes, turns := count, 0, 1
	var job lakerecords.CleanupJob
	for {
		j, ready, e := step(restarted)
		if e != nil {
			t.Fatal("resume", e)
		}
		turns++
		cur, n, size, frozen := checkpoint()
		maxCount, maxBytes, maxFrozen = max(maxCount, n), max(maxBytes, size), max(maxFrozen, frozen)
		if ready {
			job = j
			break
		}
		if cur <= previous || cur > previous+8 || frozen > 64<<10 {
			t.Fatal("unbounded or stuck checkpoint", previous, cur, frozen)
		}
		previous = cur
	}
	want := fmt.Sprintf("%sdata/%05d-%s.parquet", fixture.Root, 0, strings.Repeat("x", 480))
	if len(job.Selection.CandidateFiles) != 1 || job.Selection.CandidateFiles[0] != want || job.Selection.Reachability != "manifest-pages-v1" || job.Selection.RetainedFiles != -1 || len(job.Selection.RetainedPaths) != 0 || maxCount <= 8192 || maxBytes <= 4<<20 {
		t.Fatal("incorrect or insufficient large proof", job.Selection, maxCount, maxBytes)
	}
	_, count, _, frozen := checkpoint()
	if count != 0 || frozen != 2 {
		t.Fatal("transient evidence not reclaimed", count, frozen)
	}
	assertNoManifests := func() {
		t.Helper()
		var n int
		if e := control.QueryRow(`SELECT count(*) FROM lake_admission.cleanup_manifests WHERE namespace=$1`, warehouse).Scan(&n); e != nil || n != 0 {
			t.Fatal("transient manifest evidence not reclaimed", n, e)
		}
	}
	assertNoManifests()
	if err = a.CancelCleanup(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRetention(ctx, r); err != nil {
		t.Fatal(err)
	}
	// Cancel a new generation after it has persisted candidate rows.
	next, err := a.ReserveRetention(ctx, c, r.Generation, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	r = next
	for i := 0; i < 2; i++ {
		if _, _, e := step(a); e != nil {
			t.Fatal(e)
		}
	}
	if _, n, _, _ := checkpoint(); n == 0 {
		t.Fatal("cancellation did not exercise candidate state")
	}
	if err = a.CancelCleanup(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, n, _, _ := checkpoint(); n != 0 {
		t.Fatal("cancel left candidate state")
	}
	assertNoManifests()
	if _, _, e := step(a); !errors.Is(e, lakerecords.ErrConflict) {
		t.Fatal("cancelled generation revived", e)
	}
	if err = a.ReleaseRetention(ctx, r); err != nil {
		t.Fatal(err)
	}
	// A same-hash/different-path row must refuse the entire page transaction.
	next, err = a.ReserveRetention(ctx, c, r.Generation, lakerecords.RetentionOptions{ProtectMutations: true})
	if err != nil {
		t.Fatal(err)
	}
	r = next
	if _, _, e := step(a); e != nil {
		t.Fatal(e)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(want)))
	if _, e := control.Exec(`INSERT INTO lake_admission.cleanup_candidates(namespace,scope,generation,path_hash,path) SELECT namespace,scope,generation,$2,$3 FROM lake_admission.cleanup_plans WHERE namespace=$1`, warehouse, hash, fixture.Root+"data/collision.parquet"); e != nil {
		t.Fatal(e)
	}
	if _, _, e := step(a); !errors.Is(e, lakerecords.ErrEvidence) {
		t.Fatal("hash collision accepted", e)
	}
	if cur, n, _, _ := checkpoint(); cur != 0 || n != 1 {
		t.Fatal("failed page partially committed", cur, n)
	}
	assertNoManifests()
	if err = a.CancelCleanup(ctx, r); err != nil {
		t.Fatal(err)
	}
	if err = a.ReleaseRetention(ctx, r); err != nil {
		t.Fatal(err)
	}
	t.Logf("MANIFEST_PAGES_RESULT warehouse=%s entries=9001 retained=9000 candidates=1 turns=%d peak_candidate_rows=%d peak_path_bytes=%d max_checkpoint_bytes=%d lost_commit_recovered=true cancellation_cleared=true collision_rollback=true elapsed_ms=%d", warehouse, turns, maxCount, maxBytes, maxFrozen, time.Since(started).Milliseconds())
}
