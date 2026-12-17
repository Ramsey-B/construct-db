package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
)

// This is a control-plane gate. It proves publication scheduling is durable,
// bounded by current changed keys and independent of the bucket writer. The
// integrated FV2 gate must additionally qualify protected cuts and Iceberg
// occurrence publication.
func TestFieldValueWorkCoalescesPublishedChanges(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	dsn := os.Getenv("LAKE_CONTROL_DSN")
	if dsn == "" {
		dsn = "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable"
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("field_value_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	scope := scopeKey(c)
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scope, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}

	request := func(commit bool, entries ...struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}) {
		t.Helper()
		w := admissionWork{scope: scope}
		for _, entry := range entries {
			w.mutations = append(w.mutations, Mutation{Key: jsonprofile.RecordKey{Collection: c, RecordID: entry.id}, Delete: entry.deleted})
			w.plans = append(w.plans, publicationPlan{Revision: entry.revision, Unchanged: entry.unchanged})
		}
		tx, txErr := db.BeginTx(ctx, nil)
		if txErr != nil {
			t.Fatal(txErr)
		}
		if txErr = a.requestFieldValueRefresh(ctx, tx, w); txErr != nil {
			_ = tx.Rollback()
			t.Fatal(txErr)
		}
		if commit {
			txErr = tx.Commit()
		} else {
			txErr = tx.Rollback()
		}
		if txErr != nil {
			t.Fatal(txErr)
		}
	}
	assertState := func(wantGeneration, wantChanges int64, wantRevision int64, wantDeleted bool) {
		t.Helper()
		var generation int64
		var backfill bool
		if err = db.QueryRowContext(ctx, `SELECT requested,backfill_required FROM lake_admission.field_value_work
WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&generation, &backfill); err != nil {
			t.Fatal(err)
		}
		if generation != wantGeneration || !backfill {
			t.Fatalf("work state generation=%d backfill=%t", generation, backfill)
		}
		var count int64
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_changes
WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != wantChanges {
			t.Fatalf("change count=%d want=%d", count, wantChanges)
		}
		if wantRevision > 0 {
			var revision int64
			var deleted bool
			if err = db.QueryRowContext(ctx, `SELECT record_revision,deleted FROM lake_admission.field_value_changes
WHERE namespace=$1 AND scope=$2 AND record_hash=$3`, a.namespace, scope, hashString("hot-record")).Scan(&revision, &deleted); err != nil {
				t.Fatal(err)
			}
			if revision != wantRevision || deleted != wantDeleted {
				t.Fatalf("coalesced revision=%d deleted=%t", revision, deleted)
			}
		}
	}

	// A first no-op still enrolls the collection for a full initial backfill.
	request(true, struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}{"hot-record", 1, false, true})
	assertState(1, 0, 0, false)

	request(true, struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}{"hot-record", 2, false, false})
	request(true, struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}{"hot-record", 3, true, false})
	assertState(3, 1, 3, true)

	// One publication generation can carry many keys, while another no-op does
	// not manufacture work. A rolled-back receipt transaction cannot leak work.
	request(true,
		struct {
			id        string
			revision  int64
			deleted   bool
			unchanged bool
		}{"cold-record", 1, false, false},
		struct {
			id        string
			revision  int64
			deleted   bool
			unchanged bool
		}{"third-record", 1, false, false})
	request(true, struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}{"cold-record", 1, false, true})
	request(false, struct {
		id        string
		revision  int64
		deleted   bool
		unchanged bool
	}{"rolled-back", 1, false, false})
	assertState(4, 3, 3, true)

	work, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || !work.Backfill || work.Generation != 4 || len(work.Changes) != 0 {
		t.Fatal("initial backfill claim", found, work, err)
	}
	if _, duplicate, claimErr := a.claimFieldValueWork(ctx); claimErr != nil || duplicate {
		t.Fatal("leased work was claimed twice", duplicate, claimErr)
	}
	if err = a.releaseFieldValueWork(ctx, work, 0); err != nil {
		t.Fatal(err)
	}
	if _, found, err = a.claimFieldValueWork(ctx); err != nil || !found {
		t.Fatal("released work was not reclaimable", found, err)
	}

	// Model a successful backfill checkpoint. The next claim is incremental and
	// returns only changes newer than the completed generation.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET backfill_required=false,completed=3,lease_until='-infinity',ready_at=clock_timestamp()
	WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM lake_admission.field_value_changes
	WHERE namespace=$1 AND scope=$2 AND generation<=3`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	work, found, err = a.claimFieldValueWork(ctx)
	if err != nil || !found || work.Backfill || work.Generation != 4 || len(work.Changes) != 2 {
		t.Fatal("incremental claim", found, work, err)
	}

	loads := 0
	reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
		loads++
		return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 17,
			MetadataLocation: "s3://field-value-test/00017.metadata.json"}, nil
	}, QueryReaderOptions{ProtectCuts: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows)
VALUES($1,$2,'00000000-0000-0000-0000-000000000001',17,$3,10)`, a.namespace, scope, mutationIdentityVersion); err != nil {
		t.Fatal(err)
	}
	jobCtx, stopJob := context.WithTimeout(ctx, 10*time.Second)
	job, cut, err := a.openFieldValueJob(jobCtx, reader, work, "occurrences_v2")
	stopJob()
	if err != nil || loads != 1 || job.Generation != 4 || job.TableGeneration != "occurrences_v2" || job.Pin == "" || cut.pin != job.Pin || cut.tables[c.CollectionID].SnapshotID != 17 {
		t.Fatal("initial protected job", job, loads, err)
	}
	if job.LivePopulation == nil || *job.LivePopulation != 10 {
		t.Fatal("missing exact population receipt", job.LivePopulation)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET snapshot_id=18,live_rows=11
WHERE namespace=$1 AND scope=$2`, a.namespace, scope); err != nil {
		t.Fatal(err)
	}
	if err = a.releaseFieldValueWork(ctx, work, 0); err != nil {
		t.Fatal(err)
	}
	resumed, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || resumed.Generation != work.Generation {
		t.Fatal("resume claim", found, resumed, err)
	}
	jobCtx, stopJob = context.WithTimeout(ctx, 10*time.Second)
	reopened, reopenedCut, err := a.openFieldValueJob(jobCtx, reader, resumed, "occurrences_v2")
	stopJob()
	if err != nil || loads != 1 || reopened.Pin != job.Pin || reopened.Snapshot.TableUUID != job.Snapshot.TableUUID ||
		reopened.Snapshot.SnapshotID != job.Snapshot.SnapshotID || reopened.Snapshot.MetadataLocation != job.Snapshot.MetadataLocation || reopenedCut.pin != job.Pin {
		t.Fatal("protected job did not resume", reopened, loads, err)
	}
	if n, e := (&FieldValueWorker{}).countSource(ctx, reopenedCut, reopened); e != nil || n != 10 {
		t.Fatal("resumed job lost its prior population receipt", n, e)
	}
	if err = a.abandonFieldValueJob(ctx, resumed); err != nil {
		t.Fatal(err)
	}
	var pins int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins
	WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, job.Pin).Scan(&pins); err != nil || pins != 0 {
		t.Fatal("abandoned protected pin retained", pins, err)
	}

	// A deployment that changes the physical occurrence generation must
	// automatically schedule a full rebuild. It must not treat the next small
	// incremental batch as complete coverage of the new, empty tables.
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
	 requested=4,completed=4,backfill_required=false,coverage_status='complete',
	 source_table_uuid=$3,source_snapshot='17',
	 derived_table_name='occurrences_v2_s0000',derived_table_uuid=$4,derived_snapshot='21',
	 posting_table_name='occurrences_v2_s0000_p',posting_table_uuid=$5,posting_snapshot='22',
	 expected_records=10,indexed_records=10,lease_until='-infinity'
	 WHERE namespace=$1 AND scope=$2`, a.namespace, scope,
		"00000000-0000-0000-0000-000000000001",
		"00000000-0000-0000-0000-000000000002",
		"00000000-0000-0000-0000-000000000003"); err != nil {
		t.Fatal(err)
	}
	page, next, err := a.fieldValueGenerationPage(ctx, "", 100)
	if err != nil || next != "" || len(page) != 1 || page[0].DerivedTable != "occurrences_v2_s0000" {
		t.Fatal("generation audit page", len(page), next, err)
	}
	if err = a.requestFieldValueGenerationRebuild(ctx, page[0], "occurrences_v3_s0000", "occurrences_v3_s0000_p"); err != nil {
		t.Fatal(err)
	}
	var requested int64
	var backfill bool
	if err = db.QueryRowContext(ctx, `SELECT requested,backfill_required FROM lake_admission.field_value_work
	 WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&requested, &backfill); err != nil || requested != 5 || !backfill {
		t.Fatal("generation rebuild not scheduled", requested, backfill, err)
	}
	migration, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || !migration.Backfill || migration.Generation != 5 {
		t.Fatal("generation migration claim", found, migration, err)
	}
	jobCtx, stopJob = context.WithTimeout(ctx, 10*time.Second)
	migrationJob, _, err := a.openFieldValueJob(jobCtx, reader, migration, "occurrences_v3")
	stopJob()
	if err != nil || migrationJob.TableGeneration != "occurrences_v3" {
		t.Fatal("generation migration job", migrationJob, err)
	}
	if err = a.prepareFieldValueGeneration(ctx, migration, "occurrences_v3_s0000", "occurrences_v3_s0000_p"); err != nil {
		t.Fatal(err)
	}
	var coverage string
	var derived sql.NullString
	if err = db.QueryRowContext(ctx, `SELECT coverage_status,derived_table_name FROM lake_admission.field_value_work
	 WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&coverage, &derived); err != nil || coverage != "missing" || derived.Valid {
		t.Fatal("old generation remained authorized", coverage, derived, err)
	}
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.query_pins
	 WHERE namespace=$1 AND scope=$2 AND token=$3`, a.namespace, scope, migrationJob.Pin).Scan(&pins); err != nil || pins != 0 {
		t.Fatal("generation migration retained protected pin", pins, err)
	}
}

// Tenant service turns prevent a tenant with many ready collections from
// starving a tenant with one ready collection. The queue remains work
// conserving: tenants with no eligible work do not consume a turn.
func TestFieldValueWorkTenantFairness(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("field_value_fair_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	insert := func(tenant, collection string) {
		t.Helper()
		c := jsonprofile.Collection{TenantID: tenant, CollectionID: collection}
		scope := scopeKey(c)
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scope, tenant, collection); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_tenant_service(namespace,tenant)
VALUES($1,$2) ON CONFLICT DO NOTHING`, a.namespace, tenant); err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope)
VALUES($1,$2)`, a.namespace, scope); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 8; i++ {
		insert("a-noisy", fmt.Sprintf("collection-%02d", i))
	}
	insert("z-quiet", "only-collection")
	complete := func(work fieldValueWork) {
		t.Helper()
		result, completeErr := db.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET backfill_required=false,completed=requested,lease_until='-infinity'
WHERE namespace=$1 AND scope=$2 AND attempt=$3`, a.namespace, work.Scope, work.Attempt)
		if completeErr != nil {
			t.Fatal(completeErr)
		}
		if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
			t.Fatal("complete tenant turn", count, rowsErr)
		}
	}

	first, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || first.Collection.TenantID != "a-noisy" {
		t.Fatal("deterministic first tenant turn", found, first.Collection, err)
	}
	complete(first)
	second, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || second.Collection.TenantID != "z-quiet" {
		t.Fatal("quiet tenant was starved by collection count", found, second.Collection, err)
	}
	complete(second)
	third, found, err := a.claimFieldValueWork(ctx)
	if err != nil || !found || third.Collection.TenantID != "a-noisy" {
		t.Fatal("work-conserving noisy tenant resume", found, third.Collection, err)
	}
}

func TestFieldValuePublishedCutProtection(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("field_value_cut_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	scopeKey := scopeKey(c)
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, a.namespace, scopeKey, c.TenantID, c.CollectionID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status)
VALUES($1,$2,1,0,true,'missing')`, a.namespace, scopeKey); err != nil {
		t.Fatal(err)
	}
	load := func(context.Context, string) (TableSnapshot, error) {
		return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000002", SnapshotID: 22,
			MetadataLocation: "s3://field-value-test/metadata/22.metadata.json"}, nil
	}
	if _, err = a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("missing nullable coverage did not fail closed", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
requested=1,completed=1,backfill_required=false,coverage_status='complete',source_table_uuid=$3,source_snapshot='11',
derived_table_name='occurrences_v1',derived_table_uuid=$4,derived_snapshot='21',expected_records=7,indexed_records=7,
extraction_version=$5,normalization_version=$6,digest_key_id='key-v1'
WHERE namespace=$1 AND scope=$2`,
		a.namespace, scopeKey, "00000000-0000-0000-0000-000000000001",
		"00000000-0000-0000-0000-000000000002", fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion); err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_v1',$2,'22')`,
		a.namespace, "00000000-0000-0000-0000-000000000002"); err != nil {
		t.Fatal(err)
	}
	cut, err := a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load)
	if err != nil || cut.Snapshot.SnapshotID != 21 || cut.Coverage.IndexedRecords != 7 {
		t.Fatal("published cut", cut, err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- a.UseFieldValueCut(ctx, cut, func(_ context.Context, snapshot TableSnapshot) error {
			if snapshot.SnapshotID != 21 {
				return ErrEvidence
			}
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	if err = a.ReleaseFieldValueCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	prune := func() int {
		t.Helper()
		tx, txErr := db.BeginTx(ctx, nil)
		if txErr != nil {
			t.Fatal(txErr)
		}
		defer tx.Rollback()
		if txErr = pruneFieldValuePins(ctx, tx, a.namespace, "occurrences_v1"); txErr != nil {
			t.Fatal(txErr)
		}
		var count int
		if txErr = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_pins
WHERE namespace=$1 AND table_name='occurrences_v1'`, a.namespace).Scan(&count); txErr != nil {
			t.Fatal(txErr)
		}
		if txErr = tx.Commit(); txErr != nil {
			t.Fatal(txErr)
		}
		return count
	}
	if count := prune(); count != 1 {
		t.Fatal("active execution lost protection", count)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if count := prune(); count != 0 {
		t.Fatal("released cut was not pruned", count)
	}
	if _, err = db.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET reclaim_state='expiring'
WHERE namespace=$1 AND table_name='occurrences_v1'`, a.namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = a.CaptureFieldValueCut(ctx, fieldvalue.Scope{Tenant: c.TenantID, Namespace: a.namespace, Collection: c.CollectionID}, load); !errors.Is(err, ErrBackpressure) {
		t.Fatal("expiration did not fence new cut", err)
	}
}

func TestFieldValueShardWriteLane(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated PostgreSQL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", "postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a := &Admission{control: db, store: &Store{}, namespace: fmt.Sprintf("field_value_lane_%d", time.Now().UnixNano())}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	loads := 0
	load := func(context.Context, string) (TableSnapshot, error) {
		loads++
		return TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000003", SnapshotID: 0,
			MetadataLocation: "s3://field-value-test/metadata/00000.metadata.json"}, nil
	}
	if err = a.ensureFieldValueShard(ctx, "occurrences_v1_s0000", load); err != nil {
		t.Fatal(err)
	}
	if err = a.ensureFieldValueShard(ctx, "occurrences_v1_s0000", load); err != nil || loads != 1 {
		t.Fatal("idempotent shard registration", loads, err)
	}

	type result struct {
		token string
		err   error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			token, beginErr := a.beginFieldValueWrite(ctx, "occurrences_v1_s0000")
			results <- result{token: token, err: beginErr}
		}()
	}
	close(start)
	first, second := <-results, <-results
	winner, loser := first, second
	if winner.err != nil {
		winner, loser = second, first
	}
	if winner.err != nil || winner.token == "" || !errors.Is(loser.err, ErrBackpressure) || loser.token != "" {
		t.Fatal("shared shard admitted concurrent writers", first, second)
	}
	if err = a.finishFieldValueWrite("occurrences_v1_s0000", winner.token); err != nil {
		t.Fatal(err)
	}
	token, err := a.beginFieldValueWrite(ctx, "occurrences_v1_s0000")
	if err != nil || token == "" {
		t.Fatal("write lane did not reopen", token, err)
	}
	if err = a.finishFieldValueWrite("occurrences_v1_s0000", token); err != nil {
		t.Fatal(err)
	}
}
