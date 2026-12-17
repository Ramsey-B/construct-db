package lakerecords

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

// Real ordinary admission/publication and indexing over MinIO/Iceberg. Workers
// are stepped deliberately so a 192-key backlog exists after a 64-record base.
// This is an integrated correctness test, not HTTP throughput or LLM evidence.
func TestFieldValueIncrementalBucketPages(t *testing.T) {
	if os.Getenv("FIELD_VALUE_PAGE_BUCKET_TEST") != "1" {
		t.Skip("explicit local bucket fixture")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(preparedDecisionError(e))
		}
	}
	namespace := fmt.Sprintf("change_pages_%d", time.Now().UnixNano())
	load, err := indexCostLoader(ctx, namespace)
	must(err)
	store, err := New(completeQueryWriterOpen, "lake", namespace)
	must(err)
	store, err = store.WithPublicationSnapshotLoader(load)
	must(err)
	control, err := sql.Open("pgx", "postgres://lake:count-task-local-test@control:5432/lake_control?sslmode=disable")
	must(err)
	defer control.Close()
	a, err := NewAdmission(control, store, namespace)
	must(err)
	must(a.Init(ctx))
	reader, err := NewQueryReader(a, load, QueryReaderOptions{ProtectCuts: true, ReuseEngine: true, Open: completeQueryReaderOpen})
	must(err)
	defer reader.Close()
	lake, err := NewFieldValueLake(completeQueryWriterOpen, "lake", namespace, "occurrences_v2", 16)
	must(err)
	must(lake.Ensure(ctx))
	worker, err := NewFieldValueWorker(a, reader, lake, load, "occurrences_v2", false)
	must(err)
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "items"}
	must(store.EnsureCollection(ctx, collection))
	admit := func(first, last int) {
		t.Helper()
		var writes []Write
		for i := first; i < last; i++ {
			key := jsonprofile.RecordKey{Collection: collection, RecordID: fmt.Sprintf("i%03d", i)}
			op, e := a.IssueOperation(ctx, key)
			must(e)
			writes = append(writes, Write{Key: key, OperationID: op, Raw: []byte(fmt.Sprintf(`{"label":"bucket%d","owner":"u%d","cost":%d}`, i%4, i%32, i+1))})
		}
		_, e := a.Submit(ctx, writes)
		must(e)
		for turn := 0; turn < 8; turn++ {
			worked, e := a.Step(ctx)
			must(e)
			if !worked {
				return
			}
		}
		t.Fatal("admission did not drain")
	}
	ready := func() (int64, int64, int64) {
		t.Helper()
		var requested, completed, records int64
		must(control.QueryRowContext(ctx, `SELECT requested,completed,indexed_records FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, namespace, scopeKey(collection)).Scan(&requested, &completed, &records))
		return requested, completed, records
	}
	admit(0, 64)
	for turn := 0; turn < 8; turn++ {
		worked, e := worker.Step(ctx)
		must(e)
		if !worked {
			break
		}
		r, c, n := ready()
		if r == c && n == 64 {
			break
		}
	}
	r, c, n := ready()
	if r != c || n != 64 {
		t.Fatal("base not indexed", r, c, n)
	}
	admit(64, 192)
	admit(192, 256)
	var queued int
	must(control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_changes WHERE namespace=$1 AND scope=$2`, namespace, scopeKey(collection)).Scan(&queued))
	if queued != 192 {
		t.Fatal("missing backlog", queued)
	}
	worked, err := worker.Step(ctx)
	must(err)
	if !worked {
		t.Fatal("no first page")
	}
	r, c, n = ready()
	if r == c || n != 64 {
		t.Fatal("partial page published whole source", r, c, n)
	}
	// A new worker instance must finish the saved second page and source.
	worker, err = NewFieldValueWorker(a, reader, lake, load, "occurrences_v2", false)
	must(err)
	worked, err = worker.Step(ctx)
	must(err)
	if !worked {
		t.Fatal("no second page")
	}
	r, c, n = ready()
	if r != c || n != 256 {
		t.Fatal("full page set did not publish", r, c, n)
	}
	scope := fieldvalue.Scope{Tenant: "tenant", Namespace: namespace, Collection: "items"}
	index, err := a.CaptureFieldValuePostingCut(ctx, scope, load)
	must(err)
	defer a.ReleaseFieldValueCut(context.Background(), index)
	// The reader and worker derive the same tenant-scoped equality digest.
	postings, err := NewFieldValueLakeReader(a, completeQueryReaderOpen, load)
	must(err)
	hash, err := postings.EqualityDigest("tenant", "string", "bucket0")
	must(err)
	db, err := completeQueryReaderOpen(ctx)
	must(err)
	defer db.Close()
	var ids []string
	var complete bool
	must(a.UseFieldValueCut(ctx, index, func(ctx context.Context, s TableSnapshot) error {
		var e error
		ids, complete, e = readPostingSelection(ctx, db, s, scope, jsonprofile.StableFieldID(collection, `$["label"]`), "string", hash, postings.DigestKeyID())
		return e
	}))
	seen := map[string]bool{}
	for _, id := range ids {
		seen[id] = true
	}
	if !complete || len(ids) != 64 || len(seen) != 64 {
		t.Fatal("wrong selective membership", complete, len(ids), len(seen))
	}
	for i := 0; i < 256; i += 4 {
		if !seen[fmt.Sprintf("i%03d", i)] {
			t.Fatal("missing record", i)
		}
	}
	t.Logf("namespace=%s base=64 backlog=192 pages=2 indexed=256 selected=64 exact=true", namespace)
}
