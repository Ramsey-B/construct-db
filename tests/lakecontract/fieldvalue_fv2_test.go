package lakecontract

import (
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemapg"
)

type observedFieldValueWriter struct {
	*lakerecords.FieldValueLake
	writes     atomic.Int64
	writeNanos atomic.Int64
	maxNanos   atomic.Int64
}

type fieldValueHTTPLogFiles struct {
	dir   string
	next  atomic.Int64
	mu    sync.Mutex
	paths []string
}

type fieldValueHTTPFileStats struct {
	Requests, Get, Head, ReadBytes int64
}

// TestLakeFieldValueSelectiveUnitBackfill qualifies the autonomous grouped
// bridge that turns one pinned raw Iceberg snapshot into selectively enrolled,
// partition-conforming occurrence and posting coverage. PostgreSQL checkpoints
// source groups; the shared derived tables are never scanned during publication.
func TestLakeFieldValueSelectiveUnitBackfill(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_ICEBERG") != "1" {
		t.Skip("explicit field-value selective unit qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	warehouse, control, _, admission, collection := queueFixture(t)
	startQueueWorker(t, admission)
	records := make([]lakerecords.Write, 260)
	for i := range records {
		raw := []byte(fmt.Sprintf(`{"owner":"user-%03d","account_id":%d,"created":"2026-10-%02dT12:00:00Z","tiny":%d,"enabled":true}`, i, 1000+i, 1+i%28, i%2))
		records[i] = lakerecords.Write{Key: jsonprofile.RecordKey{Collection: collection, RecordID: fmt.Sprintf("device-%03d", i)}, Raw: raw}
	}
	for from := 0; from < len(records); from += 128 {
		to := min(from+128, len(records))
		for i := from; i < to; i++ {
			records[i].OperationID = issueOperation(t, admission, records[i].Key)
		}
		if _, err := admission.Submit(ctx, records[from:to]); err != nil {
			t.Fatal(err)
		}
		for i := from; i < to; i++ {
			waitReceipt(t, admission, records[i], 1)
		}
	}
	sourceLoad := lakeQueryLoader(t, warehouse)
	reader, err := lakerecords.NewQueryReader(admission, sourceLoad, lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cut, err := reader.Capture(ctx, collection.TenantID, []string{collection.CollectionID}, nil)
	if err != nil {
		t.Fatal(err)
	}
	source, err := cut.SchemaIdentity(collection.CollectionID)
	if err != nil {
		t.Fatal(err)
	}
	if err = reader.ReleaseCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	profiler, err := jsonprofile.New(source, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range records {
		if err = profiler.Observe(record.Raw); err != nil {
			t.Fatal(err)
		}
	}
	repo, err := schemapg.New(control, warehouse)
	if err != nil || repo.Init(ctx) != nil {
		t.Fatal("schema repository unavailable", err)
	}
	if _, err = repo.ReplaceDiscovery(ctx, 0, profiler.SummaryWithExamples(), profiler.DiscoverySignatures()); err != nil {
		t.Fatal(err)
	}
	writer, err := lakerecords.NewFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v2", 16)
	if err != nil || writer.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	derivedLoad := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	register, err := lakerecords.NewBulkRegisterCommand(lakerecords.MaintenanceCommandConfig{
		Binary: "/usr/local/bin/lake-compact", Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse, Namespace: "fieldvalue",
		Env: []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(), "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(),
			"LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey()},
	})
	if err != nil {
		t.Fatal(err)
	}
	writer, err = writer.WithBulkFileRegistrar(derivedLoad, register)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := lakerecords.NewFieldValueWorker(admission, reader, writer, derivedLoad, "occurrences_v2", false, repo)
	if err != nil {
		t.Fatal(err)
	}
	steps := 0
	for {
		var status string
		var expected, indexed int64
		if err = control.QueryRowContext(ctx, `SELECT coverage_status,expected_records,indexed_records
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, warehouse, collection.TenantID, collection.CollectionID).Scan(&status, &expected, &indexed); err != nil {
			t.Fatal(err)
		}
		if status == "complete" {
			if expected != 260 || indexed != 260 {
				t.Fatalf("coverage population=%d/%d", expected, indexed)
			}
			break
		}
		worked, stepErr := worker.Step(ctx)
		steps++
		if stepErr != nil || !worked || steps > 32 {
			t.Fatalf("selective unit step=%d worked=%t err=%v", steps, worked, stepErr)
		}
	}
	var projectionRequested, projectionCompleted int64
	if err = control.QueryRowContext(ctx, `SELECT requested,completed
FROM lake_admission.membership_projection_work WHERE namespace=$1 AND tenant=$2`,
		warehouse, collection.TenantID).Scan(&projectionRequested, &projectionCompleted); err != nil ||
		projectionRequested <= projectionCompleted {
		t.Fatalf("field-value publication did not autonomously schedule membership projection: requested=%d completed=%d err=%v",
			projectionRequested, projectionCompleted, err)
	}
	db, err := recordOpener(warehouse)(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var occurrences, postings, fields int64
	if err = db.QueryRowContext(ctx, `SELECT
	 (SELECT count(*) FROM lake.fieldvalue.occurrences_v2 WHERE tenant=? AND namespace=? AND collection=?),
	 (SELECT count(*) FROM lake.fieldvalue.occurrences_v2_p WHERE tenant=? AND namespace=? AND collection=?),
	 (SELECT count(DISTINCT field_id) FROM lake.fieldvalue.occurrences_v2 WHERE tenant=? AND namespace=? AND collection=?)`,
		collection.TenantID, warehouse, collection.CollectionID, collection.TenantID, warehouse, collection.CollectionID,
		collection.TenantID, warehouse, collection.CollectionID).Scan(&occurrences, &postings, &fields); err != nil {
		t.Fatal(err)
	}
	if occurrences != 780 || postings != 780 || fields != 3 {
		t.Fatalf("selective rows occurrences=%d postings=%d fields=%d", occurrences, postings, fields)
	}
	// The two distinct integer values must cover every parent. The discovery
	// floor still excludes this field as a global relationship target.
	id := jsonprofile.StableFieldID(collection, `$["tiny"]`)
	var parents, values int
	if err = db.QueryRowContext(ctx, `SELECT count(DISTINCT record_id),count(DISTINCT value_digest) FROM lake.fieldvalue.occurrences_v2 WHERE tenant=? AND namespace=? AND collection=? AND field_id=? AND value_type='integer'`, collection.TenantID, warehouse, collection.CollectionID, id).Scan(&parents, &values); err != nil || parents != 260 || values != 2 {
		t.Fatal("integer evidence", parents, values, err)
	}
	t.Logf("FIELD_VALUE_SELECTIVE_GROUP_RESULT records=260 occurrences=%d postings=%d fields=%d steps=%d exact=true", occurrences, postings, fields, steps)
}

var fieldValueHTTPContentLength = regexp.MustCompile(`(?i)content-length=([0-9]+)`)

func newFieldValueHTTPLogFiles(t *testing.T) *fieldValueHTTPLogFiles {
	t.Helper()
	return &fieldValueHTTPLogFiles{dir: t.TempDir()}
}

func (l *fieldValueHTTPLogFiles) opener(base lakerecords.OpenDB) lakerecords.OpenDB {
	return func(ctx context.Context) (*sql.DB, error) {
		db, err := base(ctx)
		if err != nil {
			return nil, err
		}
		path := filepath.Join(l.dir, fmt.Sprintf("http-%03d.csv", l.next.Add(1)))
		literal := "'" + strings.ReplaceAll(path, "'", "''") + "'"
		_, err = db.ExecContext(ctx, "CALL enable_logging('HTTP', storage_path = "+literal+")")
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		l.mu.Lock()
		l.paths = append(l.paths, path)
		l.mu.Unlock()
		return db, nil
	}
}

func (l *fieldValueHTTPLogFiles) take() ([]fieldValueHTTPFileStats, error) {
	l.mu.Lock()
	paths := append([]string(nil), l.paths...)
	l.paths = l.paths[:0]
	l.mu.Unlock()
	out := make([]fieldValueHTTPFileStats, 0, len(paths))
	for _, path := range paths {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		reader := csv.NewReader(file)
		reader.FieldsPerRecord = -1
		if _, err = reader.Read(); err != nil {
			file.Close()
			return nil, err
		}
		var stats fieldValueHTTPFileStats
		for {
			record, readErr := reader.Read()
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil || len(record) == 0 {
				file.Close()
				if readErr == nil {
					readErr = errors.New("empty HTTP log record")
				}
				return nil, readErr
			}
			message := record[len(record)-1]
			stats.Requests++
			switch {
			case strings.Contains(message, "'type': GET,"):
				stats.Get++
				match := fieldValueHTTPContentLength.FindStringSubmatch(message)
				if len(match) != 2 {
					file.Close()
					return nil, fmt.Errorf("GET response missing Content-Length in %s", filepath.Base(path))
				}
				length, parseErr := strconv.ParseInt(match[1], 10, 64)
				if parseErr != nil {
					file.Close()
					return nil, parseErr
				}
				stats.ReadBytes += length
			case strings.Contains(message, "'type': HEAD,"):
				stats.Head++
			default:
				file.Close()
				return nil, fmt.Errorf("unexpected nomination HTTP method in %s", filepath.Base(path))
			}
		}
		if err = file.Close(); err != nil {
			return nil, err
		}
		out = append(out, stats)
	}
	return out, nil
}

func (w *observedFieldValueWriter) observe(start time.Time, err error) error {
	elapsed := time.Since(start).Nanoseconds()
	w.writes.Add(1)
	w.writeNanos.Add(elapsed)
	for current := w.maxNanos.Load(); elapsed > current && !w.maxNanos.CompareAndSwap(current, elapsed); current = w.maxNanos.Load() {
	}
	return err
}

func (w *observedFieldValueWriter) Apply(ctx context.Context, batch fieldvalue.WriteBatch) error {
	started := time.Now()
	return w.observe(started, w.FieldValueLake.Apply(ctx, batch))
}

func (w *observedFieldValueWriter) ApplyRebuildStart(ctx context.Context, batch fieldvalue.WriteBatch) error {
	started := time.Now()
	return w.observe(started, w.FieldValueLake.ApplyRebuildStart(ctx, batch))
}

func (w *observedFieldValueWriter) ResetScope(ctx context.Context, scope fieldvalue.Scope) error {
	started := time.Now()
	return w.observe(started, w.FieldValueLake.ResetScope(ctx, scope))
}

// TestLakeFieldValueFV2Writer promotes the FV1 SQL shape into the production
// adapter boundary. It is intentionally small: lifecycle scale belongs to the
// later autonomous worker gate, while this test proves fresh-reader current-state
// semantics, scalar lineage encoding and positional-delete behavior on MinIO/S3.
func TestLakeFieldValueFV2Writer(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_ICEBERG") != "1" {
		t.Skip("explicit FV2 Iceberg writer qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	warehouse := bootstrapLake(t)
	writer, err := lakerecords.NewFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	scope := fieldvalue.Scope{Tenant: "tenant", Namespace: "default", Collection: "assets"}
	cut1 := fieldvalue.SourceCut{TableUUID: "assets-table", Snapshot: "snapshot-1"}
	canonical1, canonical2 := "owner-a", "owner-b"
	makeOccurrence := func(record string, revision int64, proof string, cut fieldvalue.SourceCut, digest string, canonical *string) fieldvalue.Occurrence {
		return fieldvalue.Occurrence{Scope: scope, FieldID: "owner-field", RecordID: record, RecordRevision: revision,
			ContentProof: proof, Origin: cut, Type: fieldvalue.TypeString, ValueDigest: digest,
			DigestKeyID: "key-v1", Canonical: canonical,
			MemberLineage: []fieldvalue.MemberPosition{{ArrayFieldID: "owners-array", Ordinal: 1}}, Count: 1,
			Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion}
	}
	seed := fieldvalue.WriteBatch{Scope: scope, Source: cut1, Records: []fieldvalue.RecordMutation{
		{RecordID: "device-1", Revision: 1, ContentProof: "proof-1", Occurrences: []fieldvalue.Occurrence{makeOccurrence("device-1", 1, "proof-1", cut1, strings.Repeat("a", 64), &canonical1)}},
		{RecordID: "device-2", Revision: 1, ContentProof: "proof-2", Occurrences: []fieldvalue.Occurrence{makeOccurrence("device-2", 1, "proof-2", cut1, strings.Repeat("b", 64), &canonical2)}},
	}}
	if err = writer.Apply(ctx, seed); err != nil {
		t.Fatal(err)
	}

	cut2 := fieldvalue.SourceCut{TableUUID: "assets-table", Snapshot: "snapshot-2"}
	replacement := makeOccurrence("device-1", 2, "proof-3", cut2, strings.Repeat("c", 64), &canonical2)
	mutation := fieldvalue.WriteBatch{Scope: scope, Source: cut2, Records: []fieldvalue.RecordMutation{
		{RecordID: "device-1", Revision: 2, ContentProof: "proof-3", Occurrences: []fieldvalue.Occurrence{replacement}},
		{RecordID: "device-2", Revision: 2, ContentProof: "proof-delete", Deleted: true},
	}}
	if err = writer.Apply(ctx, mutation); err != nil {
		t.Fatal(err)
	}

	reader := fieldValueDB(t, ctx, warehouse)
	var rows, revision, depth int64
	var record, canonical, fields, ordinals, snapshot string
	if err = reader.QueryRowContext(ctx, `SELECT count(*),min(record_id),min(record_revision),min(canonical_value),
		min(array_field_lineage),min(array_ordinal_lineage),min(lineage_depth),min(source_snapshot)
		FROM lake.fieldvalue.occurrences_v1`).Scan(&rows, &record, &revision, &canonical, &fields, &ordinals, &depth, &snapshot); err != nil {
		t.Fatal(err)
	}
	if rows != 1 || record != "device-1" || revision != 2 || canonical != canonical2 || fields != `["owners-array"]` || ordinals != `[1]` || depth != 1 || snapshot != cut2.Snapshot {
		t.Fatalf("unexpected current state rows=%d record=%s revision=%d canonical=%s lineage=%s/%s/%d source=%s",
			rows, record, revision, canonical, fields, ordinals, depth, snapshot)
	}
	var postingRows, postingRevision int64
	var postingRecord, postingDigest string
	if err = reader.QueryRowContext(ctx, `SELECT count(*),min(record_id),min(record_revision),min(value_digest)
		FROM lake.fieldvalue.occurrences_v1_p`).Scan(&postingRows, &postingRecord, &postingRevision, &postingDigest); err != nil {
		t.Fatal(err)
	}
	if postingRows != 1 || postingRecord != "device-1" || postingRevision != 2 || postingDigest != strings.Repeat("c", 64) {
		t.Fatalf("posting sidecar retained stale membership rows=%d record=%s revision=%d digest=%s",
			postingRows, postingRecord, postingRevision, postingDigest)
	}
	metadata := fieldValueTableMetadata(t, warehouse, "fieldvalue", "occurrences_v1")
	var positionDeletes, equalityDeletes int64
	if err = reader.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE content='POSITION_DELETES'),
		count(*) FILTER(WHERE content='EQUALITY_DELETES') FROM iceberg_metadata(?) WHERE status!='DELETED'`, metadata.Location).Scan(&positionDeletes, &equalityDeletes); err != nil {
		t.Fatal(err)
	}
	if positionDeletes < 1 || equalityDeletes != 0 {
		t.Fatalf("unexpected delete files positional=%d equality=%d", positionDeletes, equalityDeletes)
	}
	t.Logf("FV2_WRITER_RESULT object_store=%s current_rows=%d posting_rows=%d positional_deletes=%d equality_deletes=%d exact=true", lakeTestS3Flavor(), rows, postingRows, positionDeletes, equalityDeletes)
}

// TestLakeFieldValueFV3Reader is the first relationship-integration gate. It
// compares exact statistics, a bounded membership probe and a full pair
// measurement against an independently calculated fixture while reading only
// the protected Iceberg snapshots named by complete coverage descriptors.
func TestLakeFieldValueFV3Reader(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV3_READER") != "1" {
		t.Skip("explicit FV3 field-value reader qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	warehouse, control, _, admission, first := queueFixture(t)
	second := jsonprofile.Collection{TenantID: first.TenantID, CollectionID: "relationship-targets"}
	writer, err := lakerecords.NewFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16)
	if err != nil || writer.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	load := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	reader, err := lakerecords.NewFieldValueLakeReader(admission, recordOpener(warehouse), load)
	if err != nil {
		t.Fatal(err)
	}
	leftScope := fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: first.CollectionID}
	rightScope := fieldvalue.Scope{Tenant: second.TenantID, Namespace: warehouse, Collection: second.CollectionID}
	leftSource := fieldvalue.SourceCut{TableUUID: "11111111-1111-1111-1111-111111111111", Snapshot: "101"}
	rightSource := fieldvalue.SourceCut{TableUUID: "22222222-2222-2222-2222-222222222222", Snapshot: "202"}
	var digestNoise string
	makeRecord := func(scope fieldvalue.Scope, source fieldvalue.SourceCut, fieldID, id, digest string, count int64) fieldvalue.RecordMutation {
		proof := "proof-" + scope.Collection + "-" + id
		return fieldvalue.RecordMutation{RecordID: id, Revision: 1, ContentProof: proof,
			Occurrences: []fieldvalue.Occurrence{{Scope: scope, FieldID: fieldID, RecordID: id, RecordRevision: 1,
				ContentProof: proof, Origin: source, Type: fieldvalue.TypeString, ValueDigest: digest,
				DigestKeyID: reader.DigestKeyID(), KnownNoise: digest == digestNoise, Count: count, Extraction: fieldvalue.ExtractionVersion,
				Normalization: fieldvalue.NormalizationVersion}}}
	}
	digestA, err := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "join-a")
	if err != nil {
		t.Fatal(err)
	}
	digestB, _ := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "left-only")
	digestC, _ := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "right-only")
	digestNoise, _ = reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "active")
	digestNomination, _ := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "opaque-relationship-value")
	digestCommon, _ := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "ordinary-common-value")
	leftRecords := []fieldvalue.RecordMutation{
		makeRecord(leftScope, leftSource, "left-field", "left-1", digestA, 2),
		makeRecord(leftScope, leftSource, "left-field", "left-2", digestA, 1),
		makeRecord(leftScope, leftSource, "left-field", "left-3", digestB, 1),
		makeRecord(leftScope, leftSource, "left-field", "left-4", digestNoise, 1),
	}
	rightRecords := []fieldvalue.RecordMutation{
		makeRecord(rightScope, rightSource, "right-field", "right-1", digestA, 1),
		makeRecord(rightScope, rightSource, "right-field", "right-2", digestC, 1),
		makeRecord(rightScope, rightSource, "right-field", "right-3", digestNoise, 1),
	}
	addInteger := func(record *fieldvalue.RecordMutation, scope fieldvalue.Scope, source fieldvalue.SourceCut, fieldID, canonical string) {
		digest, digestErr := reader.EqualityDigest(scope.Tenant, fieldvalue.TypeInteger, canonical)
		if digestErr != nil {
			t.Fatal(digestErr)
		}
		record.Occurrences = append(record.Occurrences, fieldvalue.Occurrence{Scope: scope, FieldID: fieldID,
			RecordID: record.RecordID, RecordRevision: record.Revision, ContentProof: record.ContentProof,
			Origin: source, Type: fieldvalue.TypeInteger, ValueDigest: digest, DigestKeyID: reader.DigestKeyID(),
			Count: 1, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion})
	}
	addInteger(&leftRecords[0], leftScope, leftSource, "left-int", "7")
	addInteger(&leftRecords[1], leftScope, leftSource, "left-int", "8")
	addInteger(&rightRecords[0], rightScope, rightSource, "right-int", "7")
	addInteger(&rightRecords[1], rightScope, rightSource, "right-int", "9")
	addString := func(record *fieldvalue.RecordMutation, scope fieldvalue.Scope, source fieldvalue.SourceCut, fieldID, digest string) {
		record.Occurrences = append(record.Occurrences, fieldvalue.Occurrence{Scope: scope, FieldID: fieldID,
			RecordID: record.RecordID, RecordRevision: record.Revision, ContentProof: record.ContentProof,
			Origin: source, Type: fieldvalue.TypeString, ValueDigest: digest, DigestKeyID: reader.DigestKeyID(),
			Count: 1, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion})
	}
	// These opaque field names deliberately provide no lexical assistance. The
	// common value fans out across three target fields and must be truncated
	// before it can manufacture quadratic candidate pairs.
	addString(&leftRecords[0], leftScope, leftSource, "opaque-left", digestNomination)
	addString(&leftRecords[1], leftScope, leftSource, "opaque-left", digestCommon)
	addString(&rightRecords[0], rightScope, rightSource, "unrelated-name", digestNomination)
	addString(&rightRecords[0], rightScope, rightSource, "common-a", digestCommon)
	addString(&rightRecords[1], rightScope, rightSource, "common-b", digestCommon)
	addString(&rightRecords[2], rightScope, rightSource, "common-c", digestCommon)
	addArrayString := func(record *fieldvalue.RecordMutation, scope fieldvalue.Scope, source fieldvalue.SourceCut,
		fieldID, digest string, ordinal uint32) {
		addString(record, scope, source, fieldID, digest)
		record.Occurrences[len(record.Occurrences)-1].MemberLineage = []fieldvalue.MemberPosition{
			{ArrayFieldID: fieldID + "-outer", Ordinal: 0}, {ArrayFieldID: fieldID, Ordinal: ordinal},
		}
	}
	// Only digestA overlaps. The left side is a genuinely partial repeated
	// domain, so compact totals need one targeted distinct-parent lookup.
	addArrayString(&leftRecords[0], leftScope, leftSource, "left-array", digestA, 0)
	addArrayString(&leftRecords[0], leftScope, leftSource, "left-array", digestB, 1)
	addArrayString(&leftRecords[1], leftScope, leftSource, "left-array", digestB, 0)
	addArrayString(&rightRecords[0], rightScope, rightSource, "right-array", digestA, 0)
	addArrayString(&rightRecords[1], rightScope, rightSource, "right-array", digestC, 0)
	if err = writer.Apply(ctx, fieldvalue.WriteBatch{Scope: leftScope, Source: leftSource, Records: leftRecords}); err != nil {
		t.Fatal(err)
	}
	if err = writer.Apply(ctx, fieldvalue.WriteBatch{Scope: rightScope, Source: rightSource, Records: rightRecords}); err != nil {
		t.Fatal(err)
	}
	derived, err := load(ctx, "occurrences_v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_v1',$2,$3)`,
		warehouse, derived.TableUUID, strconv.FormatInt(derived.SnapshotID, 10)); err != nil {
		t.Fatal(err)
	}
	posting, err := load(ctx, "occurrences_v1_p")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,'occurrences_v1_p',$2,$3)`,
		warehouse, posting.TableUUID, strconv.FormatInt(posting.SnapshotID, 10)); err != nil {
		t.Fatal(err)
	}
	for i, item := range []struct {
		collection jsonprofile.Collection
		source     fieldvalue.SourceCut
		records    int64
	}{{first, leftSource, 4}, {second, rightSource, 3}} {
		scopeID := fmt.Sprintf("fv3-reader-%d", i)
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, warehouse, scopeID, item.collection.TenantID, item.collection.CollectionID); err != nil {
			t.Fatal(err)
		}
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
 derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,
 posting_table_name,posting_table_uuid,posting_snapshot,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,$4,'occurrences_v1',$5,$6,$7,$7,
 'occurrences_v1_p',$8,$9,$10,$11,$12)`,
			warehouse, scopeID, item.source.TableUUID, item.source.Snapshot, derived.TableUUID,
			strconv.FormatInt(derived.SnapshotID, 10), item.records, posting.TableUUID,
			strconv.FormatInt(posting.SnapshotID, 10), fieldvalue.ExtractionVersion,
			fieldvalue.NormalizationVersion, reader.DigestKeyID()); err != nil {
			t.Fatal(err)
		}
	}
	left := fieldvalue.FieldRef{Scope: leftScope, FieldID: "left-field", Type: fieldvalue.TypeString}
	right := fieldvalue.FieldRef{Scope: rightScope, FieldID: "right-field", Type: fieldvalue.TypeString}
	stats, err := reader.Statistics(ctx, left)
	if err != nil || stats.Method != "exact_digest_v1" || stats.TotalRecords != 4 || stats.KeyedRecords != 4 ||
		stats.Occurrences != 5 || stats.Memberships != 4 || stats.DistinctValues != 3 || stats.MaxMultiplicity != 2 {
		t.Fatal("inexact field statistics", stats, err)
	}
	probe, err := reader.Probe(ctx, fieldvalue.ProbeRequest{Reference: left, Target: right, MaxValues: 16})
	if err != nil || probe.Status != "exact" || probe.ReferenceDistinct == nil || *probe.ReferenceDistinct != 3 ||
		probe.MatchedDistinct == nil || *probe.MatchedDistinct != 2 {
		t.Fatal("inexact field probe", probe, err)
	}
	overflow, err := reader.Probe(ctx, fieldvalue.ProbeRequest{Reference: left, Target: right, MaxValues: 1})
	if err != nil || overflow.Status != "domain_limit_exceeded" || overflow.ObservedDistinct != 2 ||
		overflow.ReferenceDistinct != nil || overflow.MatchedDistinct != nil {
		t.Fatal("unsafe bounded probe", overflow, err)
	}
	measurement, err := reader.Measure(ctx, fieldvalue.PairRequest{Left: left, Right: right})
	if err != nil || measurement.Left.TotalRecords != 4 || measurement.Left.KeyedRecords != 4 ||
		measurement.Left.Occurrences != 5 || measurement.Left.Memberships != 4 || measurement.Left.DistinctValues != 3 ||
		measurement.Left.DuplicateValues != 1 ||
		measurement.Left.MatchedRecords != 3 || measurement.Left.MatchedMemberships != 3 ||
		measurement.Right.TotalRecords != 3 || measurement.Right.KeyedRecords != 3 || measurement.Right.DistinctValues != 3 || measurement.Right.DuplicateValues != 0 ||
		measurement.Right.MatchedRecords != 2 || measurement.Right.MatchedMemberships != 2 ||
		measurement.MatchedDistinctValues != 2 || measurement.JoinPairs != "3" || measurement.MaxKeyJoinPairs != "2" ||
		measurement.MaxMatchesPerLeft != 1 || measurement.MaxMatchesPerRight != 2 || measurement.KnownNoise == nil ||
		measurement.KnownNoise.DistinctValues != 1 || measurement.KnownNoise.LeftMemberships != 1 ||
		measurement.KnownNoise.RightMemberships != 1 || measurement.KnownNoise.JoinPairs != "1" {
		t.Fatal("inexact pair measurement", measurement, err)
	}
	integerMeasurement, err := reader.Measure(ctx, fieldvalue.PairRequest{
		Left:  fieldvalue.FieldRef{Scope: leftScope, FieldID: "left-int", Type: fieldvalue.TypeInteger},
		Right: fieldvalue.FieldRef{Scope: rightScope, FieldID: "right-int", Type: fieldvalue.TypeInteger},
	})
	if err != nil || integerMeasurement.Left.KeyedRecords != 2 || integerMeasurement.Right.KeyedRecords != 2 ||
		integerMeasurement.MatchedDistinctValues != 1 || integerMeasurement.JoinPairs != "1" {
		t.Fatal("inexact signed-int64 pair measurement", integerMeasurement, err)
	}
	arrayRequest := fieldvalue.PairRequest{
		Left:  fieldvalue.FieldRef{Scope: leftScope, FieldID: "left-array", Type: fieldvalue.TypeString},
		Right: fieldvalue.FieldRef{Scope: rightScope, FieldID: "right-array", Type: fieldvalue.TypeString},
	}
	arrayMeasurement, err := reader.Measure(ctx, arrayRequest)
	if err != nil || arrayMeasurement.Left.KeyedRecords != 2 || arrayMeasurement.Left.Memberships != 3 ||
		arrayMeasurement.Left.DistinctValues != 2 || arrayMeasurement.Left.MatchedRecords != 1 ||
		arrayMeasurement.Left.MatchedMemberships != 1 || arrayMeasurement.Right.KeyedRecords != 2 ||
		arrayMeasurement.Right.MatchedRecords != 1 || arrayMeasurement.MatchedDistinctValues != 1 ||
		arrayMeasurement.JoinPairs != "1" {
		t.Fatal("inexact partial repeated-domain measurement", arrayMeasurement, err)
	}
	if os.Getenv("FIELDVALUE_FV3_COMPACT_MEASUREMENT_ONLY") == "1" {
		t.Logf("FV3_COMPACT_MEASUREMENT_RESULT method=%s left_records=%d right_records=%d matched=%d join_pairs=%s exact=true",
			integerMeasurement.Method, integerMeasurement.Left.KeyedRecords, integerMeasurement.Right.KeyedRecords,
			integerMeasurement.MatchedDistinctValues, integerMeasurement.JoinPairs)
		return
	}
	compoundMeasurement, err := reader.MeasureCompound(ctx, fieldvalue.CompoundRequest{
		Left: []fieldvalue.FieldRef{
			{Scope: leftScope, FieldID: "left-field", Type: fieldvalue.TypeString},
			{Scope: leftScope, FieldID: "left-int", Type: fieldvalue.TypeInteger},
		},
		Right: []fieldvalue.FieldRef{
			{Scope: rightScope, FieldID: "right-field", Type: fieldvalue.TypeString},
			{Scope: rightScope, FieldID: "right-int", Type: fieldvalue.TypeInteger},
		},
	})
	if err != nil || compoundMeasurement.Method != "exact_compound_digest_v1" ||
		compoundMeasurement.Left.TotalRecords != 4 || compoundMeasurement.Left.KeyedRecords != 2 ||
		compoundMeasurement.Left.DistinctValues != 2 || compoundMeasurement.Left.MatchedRecords != 1 ||
		compoundMeasurement.Right.TotalRecords != 3 || compoundMeasurement.Right.KeyedRecords != 2 ||
		compoundMeasurement.Right.DistinctValues != 2 || compoundMeasurement.Right.MatchedRecords != 1 ||
		compoundMeasurement.MatchedDistinctValues != 1 || compoundMeasurement.JoinPairs != "1" ||
		compoundMeasurement.MaxKeyJoinPairs != "1" || compoundMeasurement.MaxMatchesPerLeft != 1 ||
		compoundMeasurement.MaxMatchesPerRight != 1 || compoundMeasurement.KnownNoise != nil {
		t.Fatal("inexact mixed-type compound measurement", compoundMeasurement, err)
	}
	nomination, err := reader.Nominate(ctx, fieldvalue.NominationRequest{
		Reference: fieldvalue.FieldRef{Scope: leftScope, FieldID: "opaque-left", Type: fieldvalue.TypeString},
		MaxValues: 16, MaxFieldsPerValue: 2, MaxCandidates: 8,
	})
	if err != nil || nomination.Status != "exact" || nomination.ObservedDistinct != 2 || nomination.PostingCuts != 1 ||
		nomination.TruncatedValueGroups != 1 || nomination.CandidatesTruncated || len(nomination.Candidates) != 1 ||
		nomination.Candidates[0].Field.Collection != second.CollectionID || nomination.Candidates[0].Field.FieldID != "unrelated-name" ||
		nomination.Candidates[0].SharedDistinctValues != 1 || !nomination.Candidates[0].Source.Complete() {
		t.Fatal("inexact posting nomination", nomination, err)
	}
	nominationSampled, err := reader.Nominate(ctx, fieldvalue.NominationRequest{
		Reference: fieldvalue.FieldRef{Scope: leftScope, FieldID: "opaque-left", Type: fieldvalue.TypeString},
		MaxValues: 1, MaxFieldsPerValue: 2, MaxCandidates: 8,
	})
	if err != nil || nominationSampled.Status != "sampled" || nominationSampled.ObservedDistinct != 2 ||
		nominationSampled.ExaminedDistinct != 1 || nominationSampled.PostingCuts != 1 || len(nominationSampled.Candidates) > 1 ||
		(len(nominationSampled.Candidates) == 1 && (nominationSampled.Candidates[0].Field.Collection != second.CollectionID ||
			nominationSampled.Candidates[0].Field.FieldID != "unrelated-name")) {
		t.Fatal("unsafe posting nomination sample", nominationSampled, err)
	}
	batchNomination, err := reader.NominateBatch(ctx, fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{
		{Scope: leftScope, FieldID: "opaque-left", Type: fieldvalue.TypeString},
		{Scope: leftScope, FieldID: "left-int", Type: fieldvalue.TypeInteger},
	}, MaxValues: 16, MaxFieldsPerValue: 2, MaxCandidates: 8})
	if err != nil || batchNomination.OccurrenceCuts != 1 || batchNomination.OccurrenceQueries != 1 ||
		batchNomination.PostingCuts != 1 || batchNomination.PostingQueries != 1 || batchNomination.PostingTableScans != 1 ||
		len(batchNomination.Results) != 2 || len(batchNomination.Results[0].Candidates) != 1 ||
		batchNomination.Results[0].Candidates[0].Field.FieldID != "unrelated-name" ||
		len(batchNomination.Results[1].Candidates) != 1 || batchNomination.Results[1].Candidates[0].Field.FieldID != "right-int" {
		t.Fatal("posting nomination did not batch mixed typed fields", batchNomination, err)
	}
	replaceConfig := lakerecords.MaintenanceCommandConfig{
		Binary: "/usr/local/bin/lake-compact", Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse,
		Namespace: "fieldvalue", Env: []string{
			"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(),
			"LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion(), "LAKE_MAINTENANCE_S3_KEY=" + lakeTestAccessKey(),
			"LAKE_MAINTENANCE_S3_SECRET=" + lakeTestSecretKey(),
		},
	}
	if lakeTestS3Flavor() == "aws" {
		replaceConfig.Env = []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestBucketOrigin(),
			"LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion()}
	}
	replace, err := lakerecords.NewBulkReplaceCommand(replaceConfig)
	if err != nil {
		t.Fatal(err)
	}
	countSummaryOnly := os.Getenv("FIELDVALUE_FV3_COUNT_SUMMARY") == "1"
	var projectedNomination fieldvalue.BatchNominationResult
	if !countSummaryOnly {
		// Build the serving projection through the same autonomous worker used by
		// collectionhost. The second unchanged nomination must use one protected,
		// source-bound projection cut and return the identical candidate set.
		if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_work(namespace,tenant)
VALUES($1,$2) ON CONFLICT(namespace,tenant) DO UPDATE SET requested=lake_admission.membership_projection_work.requested+1,
ready_at=clock_timestamp()`, warehouse, first.TenantID); err != nil {
			t.Fatal(err)
		}
		owned, ownedErr := lakerecords.NewOwnedMembershipCommand(replaceConfig)
		if ownedErr != nil {
			t.Fatal(ownedErr)
		}
		projectionLake, projectionErr := lakerecords.NewMembershipProjectionLake(admission, recordOpener(warehouse), load,
			owned, "lake", "fieldvalue")
		if projectionErr != nil {
			t.Fatal(projectionErr)
		}
		projectionWorker, projectionErr := lakerecords.NewMembershipProjectionWorker(admission, reader, projectionLake,
			filepath.Join(t.TempDir(), "membership"), lakerecords.MembershipProjectionBuildOptions{
				MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048,
			})
		if projectionErr != nil {
			t.Fatal(projectionErr)
		}
		worked, projectionErr := projectionWorker.Step(ctx)
		if projectionErr != nil || !worked {
			t.Fatal("autonomous membership projection build", worked, projectionErr)
		}
		projectedNomination, err = reader.NominateBatch(ctx, fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{
			{Scope: leftScope, FieldID: "opaque-left", Type: fieldvalue.TypeString},
			{Scope: leftScope, FieldID: "left-int", Type: fieldvalue.TypeInteger},
		}, MaxValues: 16, MaxFieldsPerValue: 2, MaxCandidates: 8})
		if err != nil || projectedNomination.Method != fieldvalue.MembershipProjectionVersion ||
			projectedNomination.PostingCuts != 1 || projectedNomination.PostingQueries != 1 ||
			projectedNomination.PostingTableScans != 1 || len(projectedNomination.Results) != 2 ||
			len(projectedNomination.Results[0].Candidates) != 1 ||
			projectedNomination.Results[0].Candidates[0].Field.FieldID != "unrelated-name" ||
			len(projectedNomination.Results[1].Candidates) != 1 ||
			projectedNomination.Results[1].Candidates[0].Field.FieldID != "right-int" {
			t.Fatal("membership projection nomination differed from exact posting oracle", projectedNomination, err)
		}
	}
	// Publish the count-bearing serving summary through the real Lakekeeper/
	// MinIO path, then prove the production reader returns the same exact answer.
	// The replacement arm advances the occurrence source, verifies the old
	// descriptor is immediately hidden, rebuilds, and proves both latest-row
	// removal and protected old-snapshot readability.
	if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant)
VALUES($1,$2) ON CONFLICT(namespace,tenant) DO UPDATE SET
requested=lake_admission.count_summary_projection_work.requested+1,ready_at=clock_timestamp()`,
		warehouse, first.TenantID); err != nil {
		t.Fatal(err)
	}
	countLake, err := lakerecords.NewCountSummaryProjectionLake(admission, recordOpener(warehouse), load,
		replace, "lake", "fieldvalue")
	if err != nil {
		t.Fatal(err)
	}
	var countCheckpoints lakerecords.CountSummaryCheckpointStore
	if os.Getenv("FIELDVALUE_FV3_BUCKET_CHECKPOINTS") == "1" {
		countCheckpoints, err = lakerecords.NewCountSummaryCheckpointCommand(replaceConfig,
			"s3://"+lakeTestValue("LAKE_TEST_BUCKET", "lake-preflight")+"/"+warehouse+"/jsonstorage-count-checkpoints/v1")
		if err != nil {
			t.Fatal(err)
		}
	}
	countWorker, err := lakerecords.NewCountSummaryProjectionWorker(admission, reader, countLake,
		filepath.Join(t.TempDir(), "count-summary"), lakerecords.MembershipProjectionBuildOptions{
			MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048,
			CountSummaryCheckpoints: countCheckpoints,
		})
	if err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := countWorker.Step(ctx); stepErr != nil || !worked {
		var stage interface{ BackgroundStage() string }
		if errors.As(stepErr, &stage) {
			t.Logf("count-summary failure stage=%s", stage.BackgroundStage())
		}
		t.Fatal("autonomous count-summary publication", worked, stepErr)
	}
	summaryMeasurement, err := reader.Measure(ctx, fieldvalue.PairRequest{Left: left, Right: right})
	if err != nil || !reflect.DeepEqual(summaryMeasurement, measurement) {
		t.Fatal("count-summary reader differed from protected occurrence oracle", summaryMeasurement, measurement, err)
	}
	summaryArrayMeasurement, err := reader.Measure(ctx, arrayRequest)
	if err != nil || !reflect.DeepEqual(summaryArrayMeasurement, arrayMeasurement) {
		t.Fatal("targeted count-summary parent lookup differed from protected occurrence oracle",
			summaryArrayMeasurement, arrayMeasurement, err)
	}
	oldSummary, err := admission.CountSummaryProjection(ctx, first.TenantID)
	if err != nil || oldSummary.Projection.ValueRows < 1 || oldSummary.Projection.FieldRows < 1 {
		t.Fatal("count-summary publication missing", oldSummary, err)
	}
	if countCheckpoints != nil {
		// Recovery gets no previous local files and no source-capable engine.
		sources, sourceErr := admission.CountSummaryProjectionSources(ctx, first.TenantID)
		if sourceErr != nil {
			t.Fatal(sourceErr)
		}
		cut, cutErr := admission.CaptureFieldValueCut(ctx, leftScope, load)
		if cutErr != nil {
			t.Fatal(cutErr)
		}
		var collections []string
		for _, source := range sources {
			if source.Occurrences.TableUUID != cut.Snapshot.TableUUID || source.Occurrences.Snapshot != fmt.Sprint(cut.Snapshot.SnapshotID) {
				t.Fatal("fixture expects one shared occurrence snapshot")
			}
			collections = append(collections, source.Coverage.Collection)
		}
		fresh := t.TempDir()
		recoverErr := admission.UseFieldValueCut(ctx, cut, func(ctx context.Context, snapshot lakerecords.TableSnapshot) error {
			localOnly := func(ctx context.Context) (*sql.DB, error) {
				db, err := sql.Open("duckdb", "")
				if err == nil {
					_, err = db.ExecContext(ctx, `SET autoinstall_known_extensions=false`)
				}
				if err != nil && db != nil {
					db.Close()
				}
				return db, err
			}
			plan, err := lakerecords.BuildCountSummaryPlanFromSnapshots(ctx, localOnly,
				[]lakerecords.CountSummaryInputCut{{Snapshot: snapshot, Collections: collections}},
				filepath.Join(fresh, "plan"), sources, lakerecords.MembershipProjectionBuildOptions{
					MemoryMiB: 128, SpillMiB: 256, Threads: 1, RowGroupRows: 2048,
					TempDir: filepath.Join(fresh, "spill"), CountSummaryCheckpoints: countCheckpoints,
				})
			if err != nil {
				return err
			}
			values, fields, err := plan.RowCounts()
			if err != nil || values != oldSummary.Projection.ValueRows || fields != oldSummary.Projection.FieldRows || len(plan.Partitions) != len(sources) {
				return fmt.Errorf("restored partition populations differ: %v", err)
			}
			_, _, err = lakerecords.LoadCountSummaryPlan(ctx, filepath.Join(fresh, "plan"))
			return err
		})
		releaseErr := admission.ReleaseFieldValueCut(ctx, cut)
		if recoverErr != nil || releaseErr != nil {
			t.Fatal("fresh-host bucket recovery", recoverErr, releaseErr)
		}
		t.Logf("COUNT_SUMMARY_BUCKET_RECOVERY partitions=%d source_scans=0 exact=true", len(sources))
	}
	oldCut, err := admission.CaptureCountSummaryProjectionCut(ctx, first.TenantID, load)
	if err != nil {
		t.Fatal(err)
	}
	oldReleased := false
	defer func() {
		if !oldReleased {
			_ = admission.ReleaseCountSummaryProjectionCut(context.Background(), oldCut)
		}
	}()

	leftSource2 := leftSource
	leftSource2.Snapshot = "102"
	updatedLeft := make([]fieldvalue.RecordMutation, len(leftRecords))
	for index, prior := range leftRecords {
		proof := "replacement-" + prior.RecordID
		updatedLeft[index] = fieldvalue.RecordMutation{RecordID: prior.RecordID, Revision: 2, ContentProof: proof}
		if prior.RecordID == "left-3" {
			continue
		}
		for _, priorOccurrence := range prior.Occurrences {
			occurrence := priorOccurrence
			occurrence.Origin = leftSource2
			occurrence.RecordRevision = 2
			occurrence.ContentProof = proof
			updatedLeft[index].Occurrences = append(updatedLeft[index].Occurrences, occurrence)
		}
	}
	if err = writer.Apply(ctx, fieldvalue.WriteBatch{Scope: leftScope, Source: leftSource2, Records: updatedLeft}); err != nil {
		t.Fatal(err)
	}
	derived2, err := load(ctx, "occurrences_v1")
	if err != nil {
		t.Fatal(err)
	}
	posting2, err := load(ctx, "occurrences_v1_p")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards
SET observed_snapshot=$3 WHERE namespace=$1 AND table_name=$2`, warehouse, "occurrences_v1",
		strconv.FormatInt(derived2.SnapshotID, 10)); err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.field_value_shards
SET observed_snapshot=$3 WHERE namespace=$1 AND table_name=$2`, warehouse, "occurrences_v1_p",
		strconv.FormatInt(posting2.SnapshotID, 10)); err != nil {
		t.Fatal(err)
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
source_snapshot=$3,derived_snapshot=$4,posting_snapshot=$5
WHERE namespace=$1 AND scope=$2`, warehouse, "fv3-reader-0", leftSource2.Snapshot,
		strconv.FormatInt(derived2.SnapshotID, 10), strconv.FormatInt(posting2.SnapshotID, 10)); err != nil {
		t.Fatal(err)
	}
	if _, err = admission.CountSummaryProjection(ctx, first.TenantID); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatalf("stale count summary remained authoritative after source advance: %v", err)
	}
	fallbackMeasurement, err := reader.Measure(ctx, fieldvalue.PairRequest{Left: left, Right: right})
	if err != nil || fallbackMeasurement.Left.TotalRecords != 4 || fallbackMeasurement.Left.KeyedRecords != 3 ||
		fallbackMeasurement.Left.DistinctValues != 2 || fallbackMeasurement.Left.MatchedRecords != 3 ||
		fallbackMeasurement.MatchedDistinctValues != 2 || fallbackMeasurement.JoinPairs != "3" {
		t.Fatal("stale-summary fallback was not exact", fallbackMeasurement, err)
	}
	if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.count_summary_projection_work(namespace,tenant)
VALUES($1,$2) ON CONFLICT(namespace,tenant) DO UPDATE SET
requested=lake_admission.count_summary_projection_work.requested+1,ready_at=clock_timestamp()`,
		warehouse, first.TenantID); err != nil {
		t.Fatal(err)
	}
	if worked, stepErr := countWorker.Step(ctx); stepErr != nil || !worked {
		t.Fatal("count-summary replacement", worked, stepErr)
	}
	replacementMeasurement, err := reader.Measure(ctx, fieldvalue.PairRequest{Left: left, Right: right})
	if err != nil || !reflect.DeepEqual(replacementMeasurement, fallbackMeasurement) {
		t.Fatal("replacement summary differed from exact fallback", replacementMeasurement, fallbackMeasurement, err)
	}
	newSummary, err := admission.CountSummaryProjection(ctx, first.TenantID)
	if err != nil || newSummary.Projection.Generation == oldSummary.Projection.Generation {
		t.Fatal("count-summary generation did not advance", newSummary, err)
	}
	newValues, err := load(ctx, newSummary.ValuesTable)
	if err != nil {
		t.Fatal(err)
	}
	checkDigest := func(snapshot lakerecords.TableSnapshot) int64 {
		t.Helper()
		db, openErr := recordOpener(warehouse)(ctx)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer db.Close()
		var rows int64
		if queryErr := db.QueryRowContext(ctx, `SELECT count(*)::BIGINT FROM iceberg_scan(?,snapshot_from_id:=?)
WHERE tenant=? AND namespace=? AND collection=? AND field_id='left-field' AND value_digest=?`,
			snapshot.MetadataLocation, snapshot.SnapshotID, first.TenantID, warehouse,
			first.CollectionID, digestB).Scan(&rows); queryErr != nil {
			t.Fatal(queryErr)
		}
		return rows
	}
	if rows := checkDigest(newValues); rows != 0 {
		t.Fatalf("replacement summary retained removed digest: rows=%d", rows)
	}
	oldRows := int64(-1)
	if err = admission.UseCountSummaryProjectionCut(ctx, oldCut,
		func(_ context.Context, values, _ lakerecords.TableSnapshot) error {
			oldRows = checkDigest(values)
			return nil
		}); err != nil || oldRows != 1 {
		t.Fatal("protected old summary snapshot was not readable", oldRows, err)
	}
	if err = admission.ReleaseCountSummaryProjectionCut(ctx, oldCut); err != nil {
		t.Fatal(err)
	}
	oldReleased = true
	if err = admission.UseCountSummaryProjectionCut(ctx, oldCut,
		func(context.Context, lakerecords.TableSnapshot, lakerecords.TableSnapshot) error { return nil }); !errors.Is(err, lakerecords.ErrQueryCut) {
		t.Fatalf("released old summary admitted a new read: %v", err)
	}
	if countSummaryOnly {
		t.Logf("COUNT_SUMMARY_LIFECYCLE_RESULT initial_exact=true targeted_partial_array_exact=true stale_hidden=true fallback_exact=true replacement_exact=true removed_absent=true old_cut_readable=true released_cut_rejected=true")
		return
	}
	if _, err = control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET coverage_status='incomplete'
WHERE namespace=$1 AND scope='fv3-reader-1'`, warehouse); err != nil {
		t.Fatal(err)
	}
	if _, err = reader.Measure(ctx, fieldvalue.PairRequest{Left: left, Right: right}); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("incomplete coverage did not fail closed", err)
	}
	if _, err = reader.MeasureCompound(ctx, fieldvalue.CompoundRequest{
		Left:  []fieldvalue.FieldRef{left, {Scope: leftScope, FieldID: "left-int", Type: fieldvalue.TypeInteger}},
		Right: []fieldvalue.FieldRef{right, {Scope: rightScope, FieldID: "right-int", Type: fieldvalue.TypeInteger}},
	}); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
		t.Fatal("incomplete compound coverage did not fail closed", err)
	}
	t.Logf("FV3_READER_RESULT statistics_exact=true probe_exact=true bounded_overflow=true pair_exact=true int64_pair_exact=true compound_pair_exact=true noise_exact=true posting_nomination_exact=true membership_projection_exact=true membership_projection_queries=%d membership_projection_scans=%d posting_common_truncated=true posting_large_domain_sampled=true posting_batch_queries=%d posting_batch_scans=%d raw_values_retained=false incomplete_failed_closed=true join_pairs=%s compound_join_pairs=%s",
		projectedNomination.PostingQueries, projectedNomination.PostingTableScans,
		batchNomination.PostingQueries, batchNomination.PostingTableScans, measurement.JoinPairs, compoundMeasurement.JoinPairs)
}

// TestLakeFieldValueFV3LargeCatalogNomination proves that catalog growth does
// not turn one source-field nomination into one Iceberg query per collection.
// A common digest is deliberately spread across separate physical shards; it
// must be suppressed by global fanout while the rare cross-shard pair survives.
func TestLakeFieldValueFV3LargeCatalogNomination(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV3_LARGE_CATALOG") != "1" {
		t.Skip("explicit FV3 large-catalog posting qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	warehouse, control, _, admission, first := queueFixture(t)
	writer, err := lakerecords.NewShardedFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16, 8)
	if err != nil || writer.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	load := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	httpLogs := newFieldValueHTTPLogFiles(t)
	reader, err := lakerecords.NewFieldValueLakeReader(admission, httpLogs.opener(recordOpener(warehouse)), load)
	if err != nil {
		t.Fatal(err)
	}

	// Put the source, rare target and three common-value distractors on five
	// different physical shards. The first eight catalog IDs cover every shard.
	collections := make([]string, 0, 10000)
	byTable := map[string]string{}
	usedCollections := map[string]bool{}
	for candidate := 0; len(byTable) < 8; candidate++ {
		collection := fmt.Sprintf("nomination-%05d", candidate)
		table, tableErr := writer.SnapshotTable(fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: collection})
		if tableErr != nil {
			t.Fatal(tableErr)
		}
		if _, exists := byTable[table]; exists {
			continue
		}
		byTable[table] = collection
		collections = append(collections, collection)
		usedCollections[collection] = true
	}
	for candidate := 0; len(collections) < 10000; candidate++ {
		collection := fmt.Sprintf("catalog-%05d", candidate)
		if !usedCollections[collection] {
			collections = append(collections, collection)
			usedCollections[collection] = true
		}
	}
	sourceCollection, rareCollection := collections[0], collections[1]
	rareDigest, err := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "rare-cross-shard-member")
	if err != nil {
		t.Fatal(err)
	}
	commonDigest, _ := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, "globally-common-member")
	makeMutation := func(collection, field string, digests ...string) fieldvalue.WriteBatch {
		scope := fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: collection}
		source := fieldvalue.SourceCut{TableUUID: "source-" + collection, Snapshot: "1"}
		proof := "proof-" + collection
		record := fieldvalue.RecordMutation{RecordID: "record", Revision: 1, ContentProof: proof}
		for _, digest := range digests {
			record.Occurrences = append(record.Occurrences, fieldvalue.Occurrence{Scope: scope, FieldID: field,
				RecordID: record.RecordID, RecordRevision: 1, ContentProof: proof, Origin: source,
				Type: fieldvalue.TypeString, ValueDigest: digest, DigestKeyID: reader.DigestKeyID(), Count: 1,
				Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion})
		}
		return fieldvalue.WriteBatch{Scope: scope, Source: source, Records: []fieldvalue.RecordMutation{record}}
	}
	batches := []fieldvalue.WriteBatch{
		makeMutation(sourceCollection, "source-field", rareDigest, commonDigest),
		makeMutation(rareCollection, "rare-target", rareDigest),
		makeMutation(collections[2], "common-one", commonDigest),
		makeMutation(collections[3], "common-two", commonDigest),
		makeMutation(collections[4], "common-three", commonDigest),
	}
	for index := 5; index < 8; index++ {
		digest, digestErr := reader.EqualityDigest(first.TenantID, fieldvalue.TypeString, fmt.Sprintf("nonmatching-shard-%d", index))
		if digestErr != nil {
			t.Fatal(digestErr)
		}
		batches = append(batches, makeMutation(collections[index], fmt.Sprintf("other-%d", index), digest))
	}
	for _, batch := range batches {
		if err = writer.Apply(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	type physicalCut struct{ occurrence, posting lakerecords.TableSnapshot }
	physical := map[string]physicalCut{}
	for _, collection := range collections[:8] {
		scope := fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: collection}
		table, tableErr := writer.SnapshotTable(scope)
		if tableErr != nil {
			t.Fatal(tableErr)
		}
		if _, exists := physical[table]; exists {
			continue
		}
		postingTable, tableErr := writer.PostingSnapshotTable(scope)
		if tableErr != nil {
			t.Fatal(tableErr)
		}
		occurrence, loadErr := load(ctx, table)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		posting, loadErr := load(ctx, postingTable)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		physical[table] = physicalCut{occurrence: occurrence, posting: posting}
		for _, item := range []struct {
			name string
			cut  lakerecords.TableSnapshot
		}{{table, occurrence}, {postingTable, posting}} {
			if _, err = control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)`, warehouse, item.name,
				item.cut.TableUUID, strconv.FormatInt(item.cut.SnapshotID, 10)); err != nil {
				t.Fatal(err)
			}
		}
	}
	recordCounts := map[string]int64{}
	for _, collection := range collections[:8] {
		recordCounts[collection] = 1
	}
	insertCatalog := func(start, end int) {
		tx, txErr := control.BeginTx(ctx, nil)
		if txErr != nil {
			t.Fatal(txErr)
		}
		defer tx.Rollback()
		for index := start; index < end; index++ {
			collection := collections[index]
			scope := fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: collection}
			table, tableErr := writer.SnapshotTable(scope)
			if tableErr != nil {
				t.Fatal(tableErr)
			}
			postingTable, tableErr := writer.PostingSnapshotTable(scope)
			if tableErr != nil {
				t.Fatal(tableErr)
			}
			cut := physical[table]
			scopeID := fmt.Sprintf("fv3-catalog-%05d", index)
			if _, txErr = tx.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection)
VALUES($1,$2,$3,$4)`, warehouse, scopeID, first.TenantID, collection); txErr != nil {
				t.Fatal(txErr)
			}
			if _, txErr = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
(namespace,scope,requested,completed,backfill_required,coverage_status,source_table_uuid,source_snapshot,
 derived_table_name,derived_table_uuid,derived_snapshot,expected_records,indexed_records,
 posting_table_name,posting_table_uuid,posting_snapshot,extraction_version,normalization_version,digest_key_id)
VALUES($1,$2,1,1,false,'complete',$3,'1',$4,$5,$6,$7,$7,$8,$9,$10,$11,$12,$13)`,
				warehouse, scopeID, "source-"+collection, table, cut.occurrence.TableUUID,
				strconv.FormatInt(cut.occurrence.SnapshotID, 10), recordCounts[collection], postingTable,
				cut.posting.TableUUID, strconv.FormatInt(cut.posting.SnapshotID, 10), fieldvalue.ExtractionVersion,
				fieldvalue.NormalizationVersion, reader.DigestKeyID()); txErr != nil {
				t.Fatal(txErr)
			}
		}
		if txErr = tx.Commit(); txErr != nil {
			t.Fatal(txErr)
		}
	}
	previous := 0
	for _, catalogSize := range []int{100, 1000, 10000} {
		insertCatalog(previous, catalogSize)
		previous = catalogSize
		started := time.Now()
		result, nominationErr := reader.NominateBatch(ctx, fieldvalue.BatchNominationRequest{References: []fieldvalue.FieldRef{{
			Scope:   fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: sourceCollection},
			FieldID: "source-field", Type: fieldvalue.TypeString}}, MaxValues: 16, MaxFieldsPerValue: 2, MaxCandidates: 8})
		elapsed := time.Since(started)
		http, httpErr := httpLogs.take()
		if httpErr != nil || len(http) != 2 {
			t.Fatalf("nomination HTTP evidence files=%d err=%v", len(http), httpErr)
		}
		if nominationErr != nil || result.OccurrenceQueries != 1 || result.PostingQueries != 1 ||
			result.PostingTableScans != 8 || len(result.Results) != 1 || result.Results[0].TruncatedValueGroups != 1 ||
			len(result.Results[0].Candidates) != 1 || result.Results[0].Candidates[0].Field.Collection != rareCollection ||
			result.Results[0].Candidates[0].Field.FieldID != "rare-target" {
			t.Fatal("large-catalog nomination lost global fanout or bounded scans", catalogSize, elapsed, result, nominationErr)
		}
		t.Logf("FV3_LARGE_CATALOG_RESULT collections=%d occurrence_queries=%d posting_queries=%d posting_scans=%d truncated_global=1 candidates=1 elapsed_ms=%d s3_requests=%d s3_get=%d s3_head=%d s3_read_bytes=%d occurrence_requests=%d occurrence_read_bytes=%d posting_requests=%d posting_read_bytes=%d exact=true",
			catalogSize, result.OccurrenceQueries, result.PostingQueries, result.PostingTableScans, elapsed.Milliseconds(),
			http[0].Requests+http[1].Requests, http[0].Get+http[1].Get, http[0].Head+http[1].Head,
			http[0].ReadBytes+http[1].ReadBytes, http[0].Requests, http[0].ReadBytes, http[1].Requests, http[1].ReadBytes)
	}
}

// TestLakeFieldValueFV2CapacityArm is run in separately resource-bounded
// containers. Comparing one worker/2 CPUs with two workers/4 CPUs tests external
// capacity scaling without pretending that oversubscribing one cgroup adds
// resources. Exactness remains a hard assertion in every arm.
func TestLakeFieldValueFV2CapacityArm(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_CAPACITY") != "1" {
		t.Skip("explicit FV2 capacity qualification")
	}
	workerCount, err := strconv.Atoi(os.Getenv("FIELDVALUE_FV2_CAPACITY_WORKERS"))
	if err != nil || workerCount < 1 || workerCount > 4 {
		t.Fatal("FIELDVALUE_FV2_CAPACITY_WORKERS must be 1-4")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	warehouse, control, store, admission, first := queueFixture(t)
	startQueueWorker(t, admission)
	baseWriter, err := lakerecords.NewShardedFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16, 8)
	if err != nil || baseWriter.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	writer := &observedFieldValueWriter{FieldValueLake: baseWriter}
	collections := make([]jsonprofile.Collection, 0, 8)
	shardTables := make([]string, 0, 8)
	usedShards := map[string]bool{}
	for candidate := 0; len(collections) < 8; candidate++ {
		collection := first
		if candidate > 0 {
			collection.CollectionID = fmt.Sprintf("capacity-%04d", candidate)
		}
		table, tableErr := writer.SnapshotTable(fieldvalue.Scope{Tenant: collection.TenantID, Namespace: warehouse, Collection: collection.CollectionID})
		if tableErr != nil {
			t.Fatal(tableErr)
		}
		if usedShards[table] {
			continue
		}
		usedShards[table] = true
		if collection != first {
			if err = store.EnsureCollection(ctx, collection); err != nil {
				t.Fatal(err)
			}
		}
		collections = append(collections, collection)
		shardTables = append(shardTables, table)
	}
	for collectionIndex, collection := range collections {
		writes := make([]lakerecords.Write, 128)
		for i := range writes {
			writes[i] = lakerecords.Write{
				Key: jsonprofile.RecordKey{Collection: collection, RecordID: fmt.Sprintf("record-%03d", i)},
				Raw: []byte(fmt.Sprintf(`{"owner":"user-%03d","score":%d}`, i%32, collectionIndex*128+i)),
			}
			writes[i].OperationID = issueOperation(t, admission, writes[i].Key)
		}
		if _, err = admission.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
		for _, write := range writes {
			waitReceipt(t, admission, write, 1)
		}
	}

	sourceLoad, derivedLoad := lakeQueryLoader(t, warehouse), lakeNamespaceLoader(t, warehouse, "fieldvalue")
	readers := make([]*lakerecords.QueryReader, 0, workerCount)
	workers := make([]*lakerecords.FieldValueWorker, 0, workerCount)
	for i := 0; i < workerCount; i++ {
		reader, readerErr := lakerecords.NewQueryReader(admission, sourceLoad,
			lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		if readerErr != nil {
			t.Fatal(readerErr)
		}
		worker, workerErr := lakerecords.NewFieldValueWorker(admission, reader, writer, derivedLoad, "occurrences_v1", false)
		if workerErr != nil {
			_ = reader.Close()
			t.Fatal(workerErr)
		}
		readers, workers = append(readers, reader), append(workers, worker)
	}
	defer func() {
		for _, reader := range readers {
			_ = reader.Close()
		}
	}()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, workerCount)
	errCount := make(chan struct{}, 1024)
	started := time.Now()
	for _, worker := range workers {
		go func() {
			done <- worker.Run(runCtx, 10*time.Millisecond, func(error) {
				select {
				case errCount <- struct{}{}:
				default:
				}
			})
		}()
	}
	deadline := time.NewTicker(20 * time.Millisecond)
	defer deadline.Stop()
	for {
		var complete int
		err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_work w
			JOIN lake_admission.collections c USING(namespace,scope)
			WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'
			AND NOT w.backfill_required AND w.completed=w.requested`, warehouse, first.TenantID).Scan(&complete)
		if err != nil {
			stop()
			t.Fatal(err)
		}
		if complete == len(collections) {
			break
		}
		select {
		case <-ctx.Done():
			stop()
			t.Fatal("capacity arm did not complete", ctx.Err())
		case <-deadline.C:
		}
	}
	elapsed := time.Since(started)
	var coveredShards int
	if err = control.QueryRowContext(ctx, `SELECT count(DISTINCT derived_table_name)
		FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'`, warehouse, first.TenantID).Scan(&coveredShards); err != nil {
		stop()
		t.Fatal(err)
	}
	if coveredShards != len(collections) {
		stop()
		t.Fatalf("coverage collapsed physical shards: %d", coveredShards)
	}
	stop()
	for range workers {
		if runErr := <-done; runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatal(runErr)
		}
	}

	db := fieldValueDB(t, ctx, warehouse)
	var rows, postingRows, records int64
	for _, table := range shardTables {
		var shardRows, shardRecords int64
		if err = db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT collection||':'||record_id)
			FROM lake.fieldvalue.`+table+` WHERE tenant=? AND namespace=?`, first.TenantID, warehouse).Scan(&shardRows, &shardRecords); err != nil {
			t.Fatal(err)
		}
		rows += shardRows
		records += shardRecords
		if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake.fieldvalue.`+table+`_p WHERE tenant=? AND namespace=?`,
			first.TenantID, warehouse).Scan(&shardRows); err != nil {
			t.Fatal(err)
		}
		postingRows += shardRows
	}
	if rows != 2048 || postingRows != 2048 || records != 1024 {
		t.Fatalf("capacity arm inexact rows=%d posting_rows=%d records=%d", rows, postingRows, records)
	}
	t.Logf("FV2_CAPACITY_RESULT workers=%d collections=%d records=%d occurrences=%d postings=%d elapsed_ms=%d records_per_second=%.3f retries=%d writer_calls=%d writer_total_ms=%d writer_max_ms=%d exact=true",
		workerCount, len(collections), records, rows, postingRows, elapsed.Milliseconds(), float64(records)/elapsed.Seconds(), len(errCount),
		writer.writes.Load(), time.Duration(writer.writeNanos.Load()).Milliseconds(), time.Duration(writer.maxNanos.Load()).Milliseconds())
}

// TestLakeFieldValueFV2HotShard deliberately routes most collections to one
// physical table while leaving work on independent shards. It proves that the
// durable per-shard writer lane prevents Iceberg commit races without starving
// unrelated shards; this is a skew/fairness gate, not another scale-factor arm.
func TestLakeFieldValueFV2HotShard(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_HOT_SHARD") != "1" {
		t.Skip("explicit FV2 hot-shard qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	warehouse, control, store, admission, first := queueFixture(t)
	startQueueWorker(t, admission)
	writer, err := lakerecords.NewShardedFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16, 8)
	if err != nil || writer.Ensure(ctx) != nil {
		t.Fatal("field-value writer unavailable", err)
	}
	hotTable, err := writer.SnapshotTable(fieldvalue.Scope{Tenant: first.TenantID, Namespace: warehouse, Collection: first.CollectionID})
	if err != nil {
		t.Fatal(err)
	}
	hot := []jsonprofile.Collection{first}
	cold := make([]jsonprofile.Collection, 0, 4)
	coldTables := map[string]bool{}
	for candidate := 1; len(hot) < 8 || len(cold) < 4; candidate++ {
		collection := first
		collection.CollectionID = fmt.Sprintf("skew-%05d", candidate)
		table, tableErr := writer.SnapshotTable(fieldvalue.Scope{Tenant: collection.TenantID, Namespace: warehouse, Collection: collection.CollectionID})
		if tableErr != nil {
			t.Fatal(tableErr)
		}
		selectCollection := false
		if table == hotTable && len(hot) < 8 {
			hot = append(hot, collection)
			selectCollection = true
		} else if table != hotTable && !coldTables[table] && len(cold) < 4 {
			cold = append(cold, collection)
			coldTables[table] = true
			selectCollection = true
		}
		if selectCollection {
			if err = store.EnsureCollection(ctx, collection); err != nil {
				t.Fatal(err)
			}
		}
	}
	collections := append(append([]jsonprofile.Collection{}, hot...), cold...)
	for collectionIndex, collection := range collections {
		writes := make([]lakerecords.Write, 32)
		for i := range writes {
			writes[i] = lakerecords.Write{
				Key: jsonprofile.RecordKey{Collection: collection, RecordID: fmt.Sprintf("record-%03d", i)},
				Raw: []byte(fmt.Sprintf(`{"owner":"user-%03d","score":%d}`, i%16, collectionIndex*32+i)),
			}
			writes[i].OperationID = issueOperation(t, admission, writes[i].Key)
		}
		if _, err = admission.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
		for _, write := range writes {
			waitReceipt(t, admission, write, 1)
		}
	}

	const workerCount = 4
	sourceLoad, derivedLoad := lakeQueryLoader(t, warehouse), lakeNamespaceLoader(t, warehouse, "fieldvalue")
	readers := make([]*lakerecords.QueryReader, 0, workerCount)
	workers := make([]*lakerecords.FieldValueWorker, 0, workerCount)
	for i := 0; i < workerCount; i++ {
		reader, readerErr := lakerecords.NewQueryReader(admission, sourceLoad,
			lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		if readerErr != nil {
			t.Fatal(readerErr)
		}
		worker, workerErr := lakerecords.NewFieldValueWorker(admission, reader, writer, derivedLoad, "occurrences_v1", false)
		if workerErr != nil {
			_ = reader.Close()
			t.Fatal(workerErr)
		}
		readers, workers = append(readers, reader), append(workers, worker)
	}
	defer func() {
		for _, reader := range readers {
			_ = reader.Close()
		}
	}()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, workerCount)
	observed := make(chan error, 4096)
	started := time.Now()
	for _, worker := range workers {
		go func() {
			done <- worker.Run(runCtx, 10*time.Millisecond, func(workerErr error) {
				select {
				case observed <- workerErr:
				default:
				}
			})
		}()
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	coldFinishedWhileHotPending := false
	for {
		var complete, hotComplete, coldComplete int
		if err = control.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE w.coverage_status='complete'),
			count(*) FILTER(WHERE w.coverage_status='complete' AND w.derived_table_name=$3),
			count(*) FILTER(WHERE w.coverage_status='complete' AND w.derived_table_name<>$3)
			FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
			WHERE w.namespace=$1 AND c.tenant=$2`, warehouse, first.TenantID, hotTable).Scan(&complete, &hotComplete, &coldComplete); err != nil {
			stop()
			t.Fatal(err)
		}
		if coldComplete == len(cold) && hotComplete < len(hot) {
			coldFinishedWhileHotPending = true
		}
		if complete == len(collections) {
			break
		}
		select {
		case <-ctx.Done():
			stop()
			t.Fatal("hot-shard arm did not complete", ctx.Err())
		case <-ticker.C:
		}
	}
	elapsed := time.Since(started)
	stop()
	for range workers {
		if runErr := <-done; runErr != nil && !errors.Is(runErr, context.Canceled) {
			t.Fatal(runErr)
		}
	}
	close(observed)
	backpressure, unexpected := 0, 0
	for workerErr := range observed {
		if errors.Is(workerErr, lakerecords.ErrBackpressure) {
			backpressure++
		} else {
			unexpected++
		}
	}
	if backpressure == 0 || backpressure > 512 || unexpected != 0 || !coldFinishedWhileHotPending {
		t.Fatalf("unsafe/unfair skew handling backpressure=%d unexpected=%d cold_before_hot=%t",
			backpressure, unexpected, coldFinishedWhileHotPending)
	}

	db := fieldValueDB(t, ctx, warehouse)
	physicalTables := map[string]bool{hotTable: true}
	for table := range coldTables {
		physicalTables[table] = true
	}
	var rows, records int64
	for table := range physicalTables {
		var tableRows, tableRecords int64
		if err = db.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT collection||':'||record_id)
			FROM lake.fieldvalue.`+table+` WHERE tenant=? AND namespace=?`, first.TenantID, warehouse).Scan(&tableRows, &tableRecords); err != nil {
			t.Fatal(err)
		}
		rows += tableRows
		records += tableRecords
	}
	if rows != 768 || records != 384 {
		t.Fatalf("hot-shard arm inexact rows=%d records=%d", rows, records)
	}
	var activeWrites int
	if err = control.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.field_value_writes
		WHERE namespace=$1`, warehouse).Scan(&activeWrites); err != nil || activeWrites != 0 {
		t.Fatal("write lease leaked", activeWrites, err)
	}
	t.Logf("FV2_SKEW_RESULT workers=%d collections=%d hot_collections=%d cold_collections=%d physical_shards=%d records=%d occurrences=%d backpressure_retries=%d cold_finished_while_hot_pending=%t elapsed_ms=%d exact=true",
		workerCount, len(collections), len(hot), len(cold), len(physicalTables), records, rows, backpressure,
		coldFinishedWhileHotPending, elapsed.Milliseconds())
}

// TestLakeFieldValueFV2PublicationSchedules proves the scheduling hook through
// actual admission/publication/receipt completion rather than invoking the
// control primitive directly.
func TestLakeFieldValueFV2PublicationSchedules(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_ICEBERG") != "1" {
		t.Skip("explicit FV2 publication scheduling qualification")
	}
	warehouse, db, _, admission, collection := queueFixture(t)
	startQueueWorker(t, admission)
	key := jsonprofile.RecordKey{Collection: collection, RecordID: "hot-device"}
	publish := func(raw string, want int64) {
		t.Helper()
		write := lakerecords.Write{Key: key, OperationID: issueOperation(t, admission, key), Raw: []byte(raw)}
		if _, err := admission.Submit(context.Background(), []lakerecords.Write{write}); err != nil {
			t.Fatal(err)
		}
		waitReceipt(t, admission, write, want)
	}
	publish(`{"owner":"user-a"}`, 1)
	publish(`{"owner":"user-b"}`, 2)
	publish(`{"owner":"user-b"}`, 3) // exact-byte no-op at the physical record layer

	var requested, changes, revision int64
	var backfill, deleted bool
	err := db.QueryRow(`SELECT w.requested,w.backfill_required,count(ch.record_hash),
		coalesce(max(ch.record_revision),0),coalesce(bool_or(ch.deleted),false)
		FROM lake_admission.field_value_work w
		JOIN lake_admission.collections c USING(namespace,scope)
		LEFT JOIN lake_admission.field_value_changes ch USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3
		GROUP BY w.requested,w.backfill_required`, warehouse, collection.TenantID, collection.CollectionID).Scan(
		&requested, &backfill, &changes, &revision, &deleted)
	if err != nil {
		t.Fatal(err)
	}
	if requested != 2 || !backfill || changes != 1 || revision != 2 || deleted {
		t.Fatalf("unexpected scheduled work requested=%d backfill=%t changes=%d revision=%d deleted=%t",
			requested, backfill, changes, revision, deleted)
	}
	t.Logf("FV2_SCHEDULING_RESULT requested=%d coalesced_changes=%d latest_revision=%d noop_generations=0 exact=true", requested, changes, revision)
}

// TestLakeFieldValueFV2AutonomousLifecycle proves the complete asynchronous
// lifecycle against PostgreSQL, the REST catalog and MinIO/S3. A restart after
// page one must reuse its immutable protected source cut. New publications are
// allowed during that backfill and are consumed by a later incremental turn.
func TestLakeFieldValueFV2AutonomousLifecycle(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("FIELDVALUE_FV2_ICEBERG") != "1" {
		t.Skip("explicit FV2 autonomous lifecycle qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	warehouse, control, _, admission, collection := queueFixture(t)
	startQueueWorker(t, admission)

	publish := func(records []lakerecords.Write, revisions map[string]int64) {
		t.Helper()
		for i := range records {
			records[i].OperationID = issueOperation(t, admission, records[i].Key)
		}
		if _, err := admission.Submit(ctx, records); err != nil {
			t.Fatal(err)
		}
		for _, record := range records {
			waitReceipt(t, admission, record, revisions[record.Key.RecordID])
		}
	}

	initial := make([]lakerecords.Write, 130)
	revisions := make(map[string]int64, len(initial))
	for i := range initial {
		id := fmt.Sprintf("device-%03d", i)
		initial[i] = lakerecords.Write{Key: jsonprofile.RecordKey{Collection: collection, RecordID: id},
			Raw: []byte(fmt.Sprintf(`{"owner":"user-%03d","tags":["managed","group-%d"],"score":%d}`, i, i%3, i))}
		revisions[id] = 1
	}
	publish(initial[:128], revisions)
	publish(initial[128:], revisions)

	writer, err := lakerecords.NewFieldValueLake(recordOpener(warehouse), "lake", "fieldvalue", "occurrences_v1", 16)
	if err != nil {
		t.Fatal(err)
	}
	if err = writer.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	baseSourceLoad := lakeQueryLoader(t, warehouse)
	derivedLoad := lakeNamespaceLoader(t, warehouse, "fieldvalue")
	newWorker := func(sourceLoad lakerecords.LoadTableSnapshot) (*lakerecords.QueryReader, *lakerecords.FieldValueWorker) {
		t.Helper()
		reader, readerErr := lakerecords.NewQueryReader(admission, sourceLoad,
			lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
		if readerErr != nil {
			t.Fatal(readerErr)
		}
		worker, workerErr := lakerecords.NewFieldValueWorker(admission, reader, writer, derivedLoad, "occurrences_v1", true)
		if workerErr != nil {
			_ = reader.Close()
			t.Fatal(workerErr)
		}
		return reader, worker
	}
	step := func(worker *lakerecords.FieldValueWorker) {
		t.Helper()
		stepCtx, stepCancel := context.WithTimeout(ctx, 2*time.Minute)
		defer stepCancel()
		worked, stepErr := worker.Step(stepCtx)
		if stepErr != nil || !worked {
			t.Fatalf("worker step worked=%t err=%v", worked, stepErr)
		}
	}

	var initialSnapshot lakerecords.TableSnapshot
	initialLoad := func(loadCtx context.Context, table string) (lakerecords.TableSnapshot, error) {
		snapshot, loadErr := baseSourceLoad(loadCtx, table)
		if loadErr == nil {
			initialSnapshot = snapshot
		}
		return snapshot, loadErr
	}
	reader1, worker1 := newWorker(initialLoad)
	step(worker1) // exactly one 128-record page, then a durable checkpoint
	var firstPin, firstCursor, firstSource string
	var firstIndexed int64
	if err = control.QueryRow(`SELECT job_pin,convert_from(job,'UTF8')::jsonb->>'cursor',
		(convert_from(job,'UTF8')::jsonb->>'indexed_records')::bigint,
		convert_from(job,'UTF8')::jsonb#>>'{snapshot,snapshot_id}'
		FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, warehouse, collection.TenantID, collection.CollectionID).Scan(
		&firstPin, &firstCursor, &firstIndexed, &firstSource); err != nil {
		t.Fatal(err)
	}
	if firstPin == "" || firstCursor != "device-127" || firstIndexed != 128 || firstSource == "" {
		t.Fatalf("bad checkpoint pin=%q cursor=%q indexed=%d source=%q", firstPin, firstCursor, firstIndexed, firstSource)
	}
	if err = reader1.Close(); err != nil {
		t.Fatal(err)
	}

	// These authoritative writes publish while the old source cut remains pinned.
	// They include replacement, deletion and insertion and must not contaminate the
	// old backfill; the next incremental generation applies all three exactly.
	changes := []lakerecords.Write{
		{Key: jsonprofile.RecordKey{Collection: collection, RecordID: "device-000"}, Raw: []byte(`{"owner":"updated","tags":["quarantine"]}`)},
		{Key: jsonprofile.RecordKey{Collection: collection, RecordID: "device-129"}, Delete: true},
		{Key: jsonprofile.RecordKey{Collection: collection, RecordID: "device-130"}, Raw: []byte(`{"owner":"new","tags":["managed","group-2"],"score":130}`)},
	}
	publish(changes, map[string]int64{"device-000": 2, "device-129": 2, "device-130": 1})

	reader2, worker2 := newWorker(baseSourceLoad)
	defer reader2.Close()
	step(worker2) // finish the old protected 130-record generation
	var completed, requested, expected, indexed int64
	var status, sourceSnapshot string
	if err = control.QueryRow(`SELECT completed,requested,coverage_status,source_snapshot,expected_records,indexed_records
		FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, warehouse, collection.TenantID, collection.CollectionID).Scan(
		&completed, &requested, &status, &sourceSnapshot, &expected, &indexed); err != nil {
		t.Fatal(err)
	}
	if completed != 2 || requested != 3 || status != "complete" || sourceSnapshot != firstSource || expected != 130 || indexed != 130 {
		t.Fatalf("bad old coverage completed/requested=%d/%d status=%s source=%s want=%s records=%d/%d",
			completed, requested, status, sourceSnapshot, firstSource, indexed, expected)
	}
	oldDerivedCut, err := admission.CaptureFieldValueCut(ctx, fieldvalue.Scope{
		Tenant: collection.TenantID, Namespace: warehouse, Collection: collection.CollectionID,
	}, derivedLoad)
	if err != nil {
		t.Fatal("capture old derived coverage", err)
	}
	oldPostingCut, err := admission.CaptureFieldValuePostingCut(ctx, fieldvalue.Scope{
		Tenant: collection.TenantID, Namespace: warehouse, Collection: collection.CollectionID,
	}, derivedLoad)
	if err != nil {
		t.Fatal("capture old posting coverage", err)
	}
	step(worker2) // incremental replacement/delete/insert on a fresh protected cut
	worked, err := worker2.Step(ctx)
	if err != nil || worked {
		t.Fatalf("queue did not drain worked=%t err=%v", worked, err)
	}

	var finalDerived string
	if err = control.QueryRow(`SELECT completed,requested,coverage_status,source_snapshot,derived_snapshot,expected_records,indexed_records
		FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3`, warehouse, collection.TenantID, collection.CollectionID).Scan(
		&completed, &requested, &status, &sourceSnapshot, &finalDerived, &expected, &indexed); err != nil {
		t.Fatal(err)
	}
	if completed != requested || completed != 3 || status != "complete" || sourceSnapshot == firstSource || expected != 130 || indexed != 130 || finalDerived == "" {
		t.Fatalf("bad final coverage completed/requested=%d/%d status=%s source=%s old=%s derived=%s records=%d/%d",
			completed, requested, status, sourceSnapshot, firstSource, finalDerived, indexed, expected)
	}

	derivedDB := fieldValueDB(t, ctx, warehouse)
	var rows, recordCount, replacedRows, deletedRows, insertedRows int64
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*),count(DISTINCT record_id),
		count(*) FILTER(WHERE record_id='device-000' AND record_revision=2),
		count(*) FILTER(WHERE record_id='device-129'),
		count(*) FILTER(WHERE record_id='device-130' AND record_revision=1)
		FROM lake.fieldvalue.occurrences_v1 WHERE tenant=? AND namespace=? AND collection=?`,
		collection.TenantID, warehouse, collection.CollectionID).Scan(&rows, &recordCount, &replacedRows, &deletedRows, &insertedRows); err != nil {
		t.Fatal(err)
	}
	if rows != 518 || recordCount != 130 || replacedRows != 2 || deletedRows != 0 || insertedRows != 4 {
		t.Fatalf("inexact current index rows=%d records=%d replacement=%d deleted=%d inserted=%d",
			rows, recordCount, replacedRows, deletedRows, insertedRows)
	}

	// A catalog response older than the queued record revision must never publish
	// false complete coverage. The first turn abandons that protected descriptor;
	// retry recaptures current and then applies the replacement.
	staleChange := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: collection, RecordID: "device-000"},
		Raw: []byte(`{"owner":"final"}`)}
	publish([]lakerecords.Write{staleChange}, map[string]int64{"device-000": 3})
	staleCalls := 0
	staleLoad := func(loadCtx context.Context, table string) (lakerecords.TableSnapshot, error) {
		staleCalls++
		if staleCalls == 1 {
			return initialSnapshot, nil
		}
		return baseSourceLoad(loadCtx, table)
	}
	reader3, worker3 := newWorker(staleLoad)
	defer reader3.Close()
	staleCtx, staleCancel := context.WithTimeout(ctx, 2*time.Minute)
	worked, staleErr := worker3.Step(staleCtx)
	staleCancel()
	if !worked || !errors.Is(staleErr, lakerecords.ErrQueryVisibility) {
		t.Fatalf("stale source was not refused worked=%t err=%v", worked, staleErr)
	}
	var jobCount int64
	if err = control.QueryRow(`SELECT completed,requested,count(job)
		FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
		WHERE w.namespace=$1 AND c.tenant=$2 AND c.collection=$3 GROUP BY completed,requested`,
		warehouse, collection.TenantID, collection.CollectionID).Scan(&completed, &requested, &jobCount); err != nil {
		t.Fatal(err)
	}
	if completed != 3 || requested != 4 || jobCount != 0 {
		t.Fatalf("stale cut changed coverage completed/requested=%d/%d jobs=%d", completed, requested, jobCount)
	}
	step(worker3)
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*),
		count(*) FILTER(WHERE record_id='device-000' AND record_revision=3)
		FROM lake.fieldvalue.occurrences_v1 WHERE tenant=? AND namespace=? AND collection=?`,
		collection.TenantID, warehouse, collection.CollectionID).Scan(&rows, &replacedRows); err != nil {
		t.Fatal(err)
	}
	if rows != 517 || replacedRows != 1 {
		t.Fatalf("stale retry inexact rows=%d replacement=%d", rows, replacedRows)
	}
	var activePins int64
	if err = control.QueryRow(`SELECT count(*) FROM lake_admission.query_pins p
		JOIN lake_admission.collections c USING(namespace,scope)
		WHERE p.namespace=$1 AND c.tenant=$2 AND c.collection=$3 AND p.until_at='infinity'`,
		warehouse, collection.TenantID, collection.CollectionID).Scan(&activePins); err != nil {
		t.Fatal(err)
	}
	if activePins != 0 {
		t.Fatalf("job pin leaked: %d", activePins)
	}
	// Merge-on-read updates remain exact without compaction, but their old data
	// files are still referenced by current delete files. Compact first, then
	// publish once through the ordinary worker so coverage advances onto the
	// compacted lineage and the reclamation gate has real unreachable versions.
	var removedDeleteFiles int
	for turn := 0; turn < 20; turn++ {
		result := fieldValueCompact(t, ctx, warehouse, oldDerivedCut.Table,
			fmt.Sprintf("fv2-reclaim-%02d", turn))
		removedDeleteFiles += result.RemovedDeleteFiles
		if result.Noop || removedDeleteFiles > 0 {
			break
		}
	}
	if removedDeleteFiles == 0 {
		t.Fatal("reclamation fixture did not materialize compacted unreachable files")
	}
	postCompact := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: collection, RecordID: "device-001"},
		Raw: []byte(`{"owner":"post-compact","tags":["managed","group-1"],"score":1}`)}
	publish([]lakerecords.Write{postCompact}, map[string]int64{"device-001": 2})
	step(worker3)

	// Expire only snapshots outside published coverage and durable reader pins.
	// Object versions are bound before the metadata commit and removed one exact
	// version at a time afterward.
	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		binary = "/usr/local/bin/lake-compact"
	}
	environment := []string{"GOMAXPROCS=2", "LAKE_MAINTENANCE_S3_ENDPOINT=" + lakeTestStorageProfileEndpoint(), "LAKE_MAINTENANCE_S3_REGION=" + lakeTestRegion()}
	if lakeTestS3Flavor() != "aws" {
		environment = append(environment, "LAKE_MAINTENANCE_S3_KEY="+lakeTestAccessKey(), "LAKE_MAINTENANCE_S3_SECRET="+lakeTestSecretKey())
	}
	command, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{
		Binary: binary, Catalog: lakeTestCatalogEndpoint(), Warehouse: warehouse,
		Namespace: "fieldvalue", Env: environment,
	}, derivedLoad)
	if err != nil {
		t.Fatal(err)
	}
	defer command.Close()
	drainReclaim := func(table string) (int64, int64) {
		t.Helper()
		for turn := 0; turn < 64; turn++ {
			worked, reclaimErr := admission.ReclaimFieldValueTable(ctx, table, derivedLoad, command, true)
			if reclaimErr != nil || !worked {
				t.Fatalf("reclaim turn %d worked=%t err=%v", turn, worked, reclaimErr)
			}
			var state string
			var generation, deleted int64
			if scanErr := control.QueryRowContext(ctx, `SELECT generation,state,deleted_objects
				FROM lake_admission.field_value_reclaims WHERE namespace=$1 AND table_name=$2`,
				warehouse, table).Scan(&generation, &state, &deleted); scanErr != nil {
				t.Fatal(scanErr)
			}
			if state == "settled" {
				return generation, deleted
			}
		}
		t.Fatal("reclamation did not settle")
		return 0, 0
	}
	firstGeneration, firstDeleted := drainReclaim(oldDerivedCut.Table)
	if err = admission.UseFieldValueCut(ctx, oldDerivedCut, func(readCtx context.Context, snapshot lakerecords.TableSnapshot) error {
		var count int64
		if readErr := derivedDB.QueryRowContext(readCtx, `SELECT count(DISTINCT record_id)
			FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=?`,
			snapshot.MetadataLocation, snapshot.SnapshotID, collection.TenantID, warehouse, collection.CollectionID).Scan(&count); readErr != nil {
			return readErr
		}
		if count != 130 {
			return fmt.Errorf("old cut records=%d", count)
		}
		return nil
	}); err != nil {
		t.Fatal("protected old derived read", err)
	}
	if err = admission.ReleaseFieldValueCut(ctx, oldDerivedCut); err != nil {
		t.Fatal(err)
	}
	secondGeneration, secondDeleted := drainReclaim(oldDerivedCut.Table)
	if secondGeneration <= firstGeneration {
		t.Fatal("released cut did not advance reclamation generation", firstGeneration, secondGeneration)
	}
	latestDerived, err := derivedLoad(ctx, oldDerivedCut.Table)
	if err != nil {
		t.Fatal(err)
	}
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_snapshots(?) WHERE snapshot_id=?`,
		latestDerived.MetadataLocation, oldDerivedCut.Snapshot.SnapshotID).Scan(&activePins); err != nil || activePins != 0 {
		t.Fatal("released old snapshot retained", activePins, err)
	}
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)
		WHERE tenant=? AND namespace=? AND collection=?`, latestDerived.MetadataLocation, latestDerived.SnapshotID,
		collection.TenantID, warehouse, collection.CollectionID).Scan(&rows); err != nil || rows != 517 {
		t.Fatal("current snapshot changed during reclamation", rows, err)
	}
	postingPinState := func(stage string) {
		t.Helper()
		var pins, live, loaded int64
		if pinErr := control.QueryRowContext(ctx, `SELECT count(*),
			count(*) FILTER(WHERE until_at>clock_timestamp()),
			count(*) FILTER(WHERE metadata_location IS NOT NULL)
			FROM lake_admission.field_value_pins
			WHERE namespace=$1 AND table_name=$2 AND snapshot=$3`, warehouse, oldPostingCut.Table,
			strconv.FormatInt(oldPostingCut.Snapshot.SnapshotID, 10)).Scan(&pins, &live, &loaded); pinErr != nil {
			t.Fatal(stage, pinErr)
		}
		if pins != 1 || live != 1 || loaded != 1 {
			t.Fatalf("%s posting pin state rows/live/loaded=%d/%d/%d", stage, pins, live, loaded)
		}
	}
	postingPinState("before posting reclaim")
	postingFirstGeneration, postingFirstDeleted := drainReclaim(oldPostingCut.Table)
	postingPinState("after posting reclaim")
	if err = admission.UseFieldValueCut(ctx, oldPostingCut, func(readCtx context.Context, snapshot lakerecords.TableSnapshot) error {
		var count int64
		if readErr := derivedDB.QueryRowContext(readCtx, `SELECT count(DISTINCT record_id)
			FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant=? AND namespace=? AND collection=?`,
			snapshot.MetadataLocation, snapshot.SnapshotID, collection.TenantID, warehouse, collection.CollectionID).Scan(&count); readErr != nil {
			return readErr
		}
		if count != 130 {
			return fmt.Errorf("old posting cut records=%d", count)
		}
		return nil
	}); err != nil {
		t.Fatal("protected old posting read", err)
	}
	if err = admission.ReleaseFieldValueCut(ctx, oldPostingCut); err != nil {
		t.Fatal(err)
	}
	postingSecondGeneration, postingSecondDeleted := drainReclaim(oldPostingCut.Table)
	if postingSecondGeneration <= postingFirstGeneration {
		t.Fatal("released posting cut did not advance reclamation generation", postingFirstGeneration, postingSecondGeneration)
	}
	latestPosting, err := derivedLoad(ctx, oldPostingCut.Table)
	if err != nil {
		t.Fatal(err)
	}
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_snapshots(?) WHERE snapshot_id=?`,
		latestPosting.MetadataLocation, oldPostingCut.Snapshot.SnapshotID).Scan(&activePins); err != nil || activePins != 0 {
		t.Fatal("released old posting snapshot retained", activePins, err)
	}
	var postingRows int64
	if err = derivedDB.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)
		WHERE tenant=? AND namespace=? AND collection=?`, latestPosting.MetadataLocation, latestPosting.SnapshotID,
		collection.TenantID, warehouse, collection.CollectionID).Scan(&postingRows); err != nil || postingRows != 517 {
		t.Fatal("current posting snapshot changed during reclamation", postingRows, err)
	}
	t.Logf("FV2_LIFECYCLE_RESULT object_store=%s pages=2 restart_pin_reused=true concurrent_publications=3 stale_cut_refused=true generations=5 rows=%d records=%d exact=true",
		lakeTestS3Flavor(), rows, recordCount)
	t.Logf("FV2_RECLAMATION_RESULT protected_old_cut=true protected_old_posting_cut=true first_generation=%d second_generation=%d posting_first_generation=%d posting_second_generation=%d exact_versions_deleted=%d posting_versions_deleted=%d current_rows=%d current_posting_rows=%d",
		firstGeneration, secondGeneration, postingFirstGeneration, postingSecondGeneration, firstDeleted+secondDeleted,
		postingFirstDeleted+postingSecondDeleted, rows, postingRows)
}
