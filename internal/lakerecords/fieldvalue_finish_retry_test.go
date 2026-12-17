package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

type finishEnrollment struct{ failure error }

func (*finishEnrollment) LoadFieldValueEnrollment(context.Context, jsonprofile.Source) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error) {
	return jsonprofile.Summary{}, nil, errors.New("finish must not reload enrollment")
}
func (e *finishEnrollment) FieldValueCoverageReady(context.Context, *sql.Tx, jsonprofile.Collection, string) error {
	return e.failure
}

func TestFieldValueFinishFailureReleasesExtendedLease(t *testing.T) {
	ctx, a, cut := countControlFixture(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := a.adoptFieldValueWork(ctx, "", 16)
	must(err)
	work, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found {
		t.Fatal("missing claim")
	}
	// Native snapshot IDs are full int64 values, not small counters. Exercise
	// publication with an exact schema-content anchor beyond both int32 and
	// float64's exact-integer range.
	const schemaContentID int64 = 9007199254740993
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.schema_content_sources(namespace,scope,table_uuid,snapshot_id,content_snapshot_id)
VALUES($1,$2,'20000000-0000-0000-0000-000000000001',17,$3)`, a.namespace, work.Scope, schemaContentID)
	must(err)
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: "20000000-0000-0000-0000-000000000001", SnapshotID: 17, MetadataLocation: "s3://finish-test/metadata/v1.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	must(err)
	defer reader.Close()
	job, _, err := a.openFieldValueJob(ctx, reader, work, "occurrences_task_test")
	must(err)
	if job.Snapshot.SchemaSnapshotID != schemaContentID {
		t.Fatal("content binding lost int64 precision", job.Snapshot.SchemaSnapshotID)
	}
	// Bucket append has finished; schema publication advances while this attempt
	// still owns its extended group lease. Inject failure late in the transaction.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET lease_until=clock_timestamp()+interval '10 minutes',schema_ready_epoch=schema_ready_epoch+1 WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope)
	must(err)
	enrollment := &finishEnrollment{failure: schemacatalog.ErrNotFound}
	w := &FieldValueWorker{admission: a, enrollment: enrollment, extractor: fieldvalue.Extractor{DigestKeyID: "key"}}
	complete := job
	complete.IndexedRecords = 64
	posting := cut.Snapshot
	posting.TableUUID = "30000000-0000-0000-0000-000000000001"
	finish := func(claim fieldValueWork, stored fieldValueJob) error {
		return w.finish(ctx, claim, stored, complete, cut.Table, cut.Snapshot, cut.Table+"_p", posting, nil)
	}
	if err = finish(work, job); !errors.Is(err, schemacatalog.ErrNotFound) {
		t.Fatal("injected error", err)
	}
	var released, due, protected bool
	var completed int64
	must(a.control.QueryRowContext(ctx, `SELECT lease_until<=clock_timestamp(),ready_at<=clock_timestamp(),completed FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope).Scan(&released, &due, &completed))
	must(a.control.QueryRowContext(ctx, `SELECT until_at='infinity' FROM lake_admission.query_pins WHERE namespace=$1 AND token=$2`, a.namespace, job.Pin).Scan(&protected))
	if !released || !due || !protected || completed != 0 {
		t.Fatal("failed finish stranded/lost work", released, due, protected, completed)
	}
	resumed, found, err := a.claimFieldValueWork(ctx)
	must(err)
	if !found || resumed.Attempt != work.Attempt+1 {
		t.Fatal("retry claim", resumed, found)
	}
	reopened, _, err := a.openFieldValueJob(ctx, reader, resumed, "occurrences_task_test")
	must(err)
	if !sameFieldValueJob(job, reopened) {
		t.Fatal("retry changed source/operation")
	}
	// A delayed failure from the old attempt must not release the new owner.
	if err = finish(work, job); !errors.Is(err, ErrConflict) {
		t.Fatal("stale finish", err)
	}
	must(a.control.QueryRowContext(ctx, `SELECT lease_until>clock_timestamp() FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope).Scan(&protected))
	if !protected {
		t.Fatal("stale finish released new owner")
	}
	enrollment.failure = nil
	// Another scope can have complete old coverage while incremental writes
	// are pending without a job marker. Publishing this scope must not rebind
	// either of that scope's physical cuts to its partially changed rows.
	other := jsonprofile.Collection{TenantID: "generic-tenant", CollectionID: "pending-other"}
	otherScope := scopeKey(other)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, otherScope, other.TenantID, other.CollectionID)
	must(err)
	_, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,derived_table_name,derived_table_uuid,derived_snapshot,posting_table_name,posting_table_uuid,posting_snapshot,expected_records,indexed_records,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,2,1,false,'complete','20000000-0000-0000-0000-000000000001','11',$3,$4,'19',$5,$6,'18',64,64,$7,$8,'key')`, a.namespace, otherScope, cut.Table, cut.Snapshot.TableUUID, cut.Table+"_p", posting.TableUUID, fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion)
	must(err)
	must(finish(resumed, reopened))
	var occurrenceSnapshot, postingSnapshot string
	must(a.control.QueryRowContext(ctx, `SELECT derived_snapshot,posting_snapshot FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, otherScope).Scan(&occurrenceSnapshot, &postingSnapshot))
	if occurrenceSnapshot != "19" || postingSnapshot != "18" {
		t.Fatal("pending scope rebound before publication", occurrenceSnapshot, postingSnapshot)
	}
	// Replaying after a successful but lost COMMIT response cannot publish twice.
	if err = finish(resumed, reopened); !errors.Is(err, ErrConflict) {
		t.Fatal("completed replay", err)
	}
	must(a.control.QueryRowContext(ctx, `SELECT completed FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope).Scan(&completed))
	if completed != job.Generation {
		t.Fatal("completion changed", completed)
	}
	var publishedSchema int64
	must(a.control.QueryRowContext(ctx, `SELECT schema_snapshot_id FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope).Scan(&publishedSchema))
	if publishedSchema != schemaContentID {
		t.Fatal("published schema identity lost precision", publishedSchema)
	}
}
