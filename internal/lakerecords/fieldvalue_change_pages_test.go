package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

// A source count does not prove that a bounded change page indexed that source.
// This reproduces the 64 existing + 192 pending -> 192 indexed / 256 advertised bug.
func TestFieldValueIncompletePageCannotFinish(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=1,completed=1,backfill_required=false WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	tx, err := a.control.BeginTx(ctx, nil)
	must(err)
	input := admissionWork{scope: scope}
	for i := 0; i < 192; i++ {
		input.mutations = append(input.mutations, Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprintf("item-%03d", i)}})
		input.plans = append(input.plans, publicationPlan{Revision: 1})
	}
	must(a.requestFieldValueRefresh(ctx, tx, input))
	must(tx.Commit())
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || work.Backfill || len(work.Changes) != 128 {
		t.Fatal("bounded incremental claim", work, found)
	}
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://page-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	completed := job
	completed.IndexedRecords = 256
	posting := cut.Snapshot
	posting.TableUUID = "30000000-0000-0000-0000-000000000001"
	w := &FieldValueWorker{admission: a, extractor: fieldvalue.Extractor{DigestKeyID: "key"}}
	err = w.finish(ctx, work, job, completed, cut.Table, cut.Snapshot, cut.Table+"_p", posting, nil)
	if !errors.Is(err, ErrEvidence) {
		t.Fatalf("unfinished page advertised complete coverage: %v", err)
	}
	var pending int
	must(a.control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_changes WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&pending))
	if pending != 192 {
		t.Fatalf("lost pending keys: %d", pending)
	}
}

// More than two pages, same-generation boundaries, hot keys, deletion and a
// process restart must preserve the entire original snapshot's changed set.
func TestFieldValueChangePagesSurviveConcurrentCoalescing(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=1,completed=1,backfill_required=false WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	request := func(n int, revision int64) {
		t.Helper()
		tx, e := a.control.BeginTx(ctx, nil)
		must(e)
		defer tx.Rollback()
		input := admissionWork{scope: scope}
		for i := 0; i < n; i++ {
			input.mutations = append(input.mutations, Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprintf("item-%03d", i)}, Delete: revision == 3})
			input.plans = append(input.plans, publicationPlan{Revision: revision})
		}
		must(a.requestFieldValueRefresh(ctx, tx, input))
		must(tx.Commit())
	}
	request(257, 1)
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found {
		t.Fatal("no work")
	}
	loads := 0
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		loads++
		return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://page-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	// All current queue entries are replaced twice, including a deletion, while
	// the job still owns revision one. The 258th key belongs only to the next job.
	request(258, 2)
	request(258, 3)
	seen := map[string]bool{}
	pages := []int{}
	w := &FieldValueWorker{admission: a, extractor: fieldvalue.Extractor{DigestKeyID: "key"}}
	for {
		pages = append(pages, len(job.Changes))
		for _, change := range job.Changes {
			if seen[change.RecordID] || change.Revision != 1 || change.Deleted {
				t.Fatal("lost immutable revision", change)
			}
			seen[change.RecordID] = true
		}
		next, e := w.nextChangePage(ctx, work, job)
		must(e)
		if next.ChangesDone {
			next.IndexedRecords = 321
			posting := cut.Snapshot
			posting.TableUUID = "30000000-0000-0000-0000-000000000001"
			// The last bucket page is already applied. Save exhaustion while
			// retaining the attempt, then interrupt coverage publication with
			// the same maintenance fence seen in the frozen growth trace.
			must(w.saveProgress(ctx, work, job, next, false))
			job = next
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='compacting' WHERE namespace=$1 AND table_name=$2`, a.namespace, cut.Table)
			must(err)
			if err = w.finish(ctx, work, job, job, cut.Table, cut.Snapshot, cut.Table+"_p", posting, nil); !errors.Is(err, ErrBackpressure) {
				t.Fatal("expected publication fence", err)
			}
			time.Sleep(15 * time.Millisecond)
			work, found, err = a.claimFieldValueWork(ctx)
			must(err)
			if !found {
				t.Fatal("final page did not resume")
			}
			job, _, err = a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
			must(err)
			if !job.ChangesDone || len(job.Changes) != 0 || !sameFieldValueJob(job, next) {
				t.Fatal("applied final page was lost", job)
			}
			// No reader is configured: touching raw data again would panic.
			restarted := &FieldValueWorker{admission: a, extractor: fieldvalue.Extractor{DigestKeyID: "key"}}
			records, readErr := restarted.readChanges(ctx, QueryCut{}, job)
			must(readErr)
			if len(records) != 0 {
				t.Fatal("completed records were read again")
			}
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='idle' WHERE namespace=$1 AND table_name=$2`, a.namespace, cut.Table)
			must(err)
			must(restarted.finish(ctx, work, job, job, cut.Table, cut.Snapshot, cut.Table+"_p", posting, nil))
			break
		}
		must(w.checkpoint(ctx, work, job, next))
		work, found, err = a.claimFieldValueWork(ctx)
		must(err)
		if !found {
			t.Fatal("no resume")
		}
		job, _, err = a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
		must(err)
		if !sameFieldValueJob(job, next) {
			t.Fatal("restart changed page")
		}
		// Simulate the restarted worker rather than reusing any worker-local state.
		w = &FieldValueWorker{admission: a, extractor: fieldvalue.Extractor{DigestKeyID: "key"}}
	}
	if len(seen) != 257 || len(pages) != 3 || pages[0] != 128 || pages[1] != 128 || pages[2] != 1 || loads != 1 {
		t.Fatal("incomplete or unbounded job", len(seen), pages, loads)
	}
	var pending, retained int
	must(a.control.QueryRowContext(ctx, `SELECT count(*),count(retained_generation) FROM lake_admission.field_value_changes WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&pending, &retained))
	if pending != 258 || retained != 0 {
		t.Fatal("completion lost newer keys or leaked prior revisions", pending, retained)
	}
	latest, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || latest.Generation <= work.Generation || len(latest.Changes) != 128 {
		t.Fatal("newer work missing", latest)
	}
	for _, change := range latest.Changes {
		if change.Revision != 3 || !change.Deleted {
			t.Fatal("newer revision lost", change)
		}
	}
}

func TestFieldValueLegacyCoveragePagingRepair(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	scope := scopeKey(fieldValueScope(cut.Coverage.Scope))
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=1,completed=1,backfill_required=false,query_field_coverage='{"version":"query-fields-v1","all":true}' WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	if err != nil {
		t.Fatal(err)
	}
	for turn := 0; turn < 2; turn++ {
		if _, err = a.control.ExecContext(ctx, fieldValueWorkDDL); err != nil {
			t.Fatal(err)
		}
		var requested, completed int64
		var status, source string
		var rebuild bool
		if err = a.control.QueryRowContext(ctx, `SELECT requested,completed,coverage_status,source_snapshot,backfill_required FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&requested, &completed, &status, &source, &rebuild); err != nil {
			t.Fatal(err)
		}
		if requested != 2 || completed != 1 || status != "incomplete" || source != cut.Coverage.Source.Snapshot || !rebuild {
			t.Fatal("unsafe or repeated migration", requested, completed, status, source, rebuild)
		}
	}
	if _, err = a.CaptureFieldValueCut(ctx, cut.Coverage.Scope, func(context.Context, string) (TableSnapshot, error) {
		t.Fatal("unsafe legacy coverage reached bucket")
		return TableSnapshot{}, nil
	}); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("legacy claim accepted", err)
	}
}

func TestFieldValueLegacyIncrementalJobRebuilds(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET requested=2,completed=1,backfill_required=false WHERE namespace=$1 AND scope=$2`, a.namespace, scope)
	must(err)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_changes(namespace,scope,record_hash,record_id,record_revision,deleted,generation) VALUES($1,$2,$3,'item',1,false,2)`, a.namespace, scope, hashString("item"))
	must(err)
	_, err = a.adoptFieldValueWork(ctx, "", 16)
	must(err)
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found {
		t.Fatal("no work")
	}
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://legacy-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	job.PagedChanges = false
	wire, err := json.Marshal(job)
	must(err)
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET job=$3,job_checksum=$4 WHERE namespace=$1 AND scope=$2`, a.namespace, scope, wire, hashString(string(wire)))
	must(err)
	w := &FieldValueWorker{admission: a}
	restarted, err := w.ensureQueryFieldCoverage(ctx, work, job, &fieldvalue.Catalog{})
	must(err)
	if !restarted {
		t.Fatal("legacy descriptor with unchanged empty catalog was accepted")
	}
	next, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || !next.Backfill {
		t.Fatal("legacy job did not enter bounded rebuild", next)
	}
}

func TestLargeFieldChangeWindow(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	a.store.projectionPreparation = &projectionPreparation{}
	c := fieldValueScope(cut.Coverage.Scope)
	scope := scopeKey(c)
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
completed=requested,backfill_required=false,indexed_records=$3,expected_records=$3
WHERE namespace=$1 AND scope=$2`, a.namespace, scope, fieldValueGroupMaxRecords+1)
	if err != nil {
		t.Fatal(err)
	}
	write := func(id string, revision int64, deleted bool) time.Time {
		t.Helper()
		tx, err := a.control.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		input := admissionWork{scope: scope, mutations: []Mutation{{Key: jsonprofile.RecordKey{Collection: c, RecordID: id}, Delete: deleted}},
			plans: []publicationPlan{{Revision: revision}}}
		if err = a.requestFieldValueRefresh(ctx, tx, input); err != nil {
			t.Fatal(err)
		}
		var ready time.Time
		if err = tx.QueryRowContext(ctx, `SELECT ready_at FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&ready); err != nil {
			t.Fatal(err)
		}
		if err = tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return ready
	}
	start := write("a", 1, false)
	if _, ok, err := a.claimFieldValueWork(ctx); err != nil || ok {
		t.Fatal("premature claim", ok, err)
	}
	if !write("b", 1, false).Equal(start) || !write("a", 2, true).Equal(start) {
		t.Fatal("subsequent changes moved the first deadline")
	}
	if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET ready_at=clock_timestamp()-interval '1 second' WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	write("c", 1, false)
	w, ok, err := a.claimFieldValueWork(ctx)
	if err != nil || !ok || w.Generation != 5 || len(w.Changes) != 3 {
		t.Fatal("expired window", w, ok, err)
	}
	seen := map[string]int64{}
	for _, change := range w.Changes {
		if change.Deleted != (change.RecordID == "a") {
			t.Fatal("incorrect deletion", change)
		}
		seen[change.RecordID] = change.Revision
	}
	if seen["a"] != 2 || seen["b"] != 1 || seen["c"] != 1 {
		t.Fatal("wrong revisions", seen)
	}
}
