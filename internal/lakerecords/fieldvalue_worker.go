package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

const (
	fieldValueBackfillPageRecords = fieldvalue.MaxMutationsPerBatch
	fieldValueBackfillPageBytes   = 64 << 20
)

// FieldValueWorker consumes the compact PostgreSQL queue and writes bulk values
// through the engine-independent selected-layout port. Ordinary turns are bounded
// to one 128-record/64-MiB backfill page or one 128-key incremental batch; native
// bulk turns additionally enforce independent file, record and source-byte bounds.
type FieldValueWorker struct {
	admission   *Admission
	reader      *QueryReader
	writer      fieldvalue.RebuildWriter
	loadDerived LoadTableSnapshot
	derivedName string
	extractor   fieldvalue.Extractor
	enrollment  fieldValueEnrollmentReader
}

type fieldValueEnrollmentReader interface {
	LoadFieldValueEnrollment(context.Context, jsonprofile.Source) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error)
}

// fieldValueCoverageNotifier is an optional transactional dependency edge. A
// schema repository implements it to schedule a new relationship-discovery
// revision exactly when complete occurrence/posting coverage becomes visible.
type fieldValueCoverageNotifier interface {
	FieldValueCoverageReady(context.Context, *sql.Tx, jsonprofile.Collection, string) error
}

type fieldValueSnapshotWriter interface {
	SnapshotTable(fieldvalue.Scope) (string, error)
}

type fieldValuePostingSnapshotWriter interface {
	PostingSnapshotTable(fieldvalue.Scope) (string, error)
}

type fieldValueAtomicRebuildWriter interface {
	ApplyRebuildStart(context.Context, fieldvalue.WriteBatch) error
}

type fieldValueBulkUnitWriter interface {
	ApplyBulkUnit(context.Context, string, bool) (FieldValueBulkPublishResult, error)
}

type fieldValueBulkGroupWriter interface {
	ApplyBulkGroup(context.Context, string) (FieldValueBulkPublishResult, error)
	BulkPartitionCounts() (int, int)
}

type fieldValueExpansionWriter interface {
	fieldValueBulkGroupWriter
	resetFields(context.Context, fieldvalue.Scope, []string) error
}

func NewFieldValueWorker(a *Admission, reader *QueryReader, writer fieldvalue.RebuildWriter, loadDerived LoadTableSnapshot, derivedName string, retainValues bool, enrollment ...fieldValueEnrollmentReader) (*FieldValueWorker, error) {
	if a == nil || reader == nil || reader.admission != a || !reader.protectCuts || writer == nil || loadDerived == nil || !identifier.MatchString(derivedName) {
		return nil, ErrEvidence
	}
	if _, ok := writer.(fieldValuePostingSnapshotWriter); !ok {
		return nil, ErrEvidence
	}
	var secret []byte
	if err := a.control.QueryRow(`SELECT secret FROM lake_admission.policy WHERE namespace=$1`, a.namespace).Scan(&secret); err != nil || len(secret) != 32 {
		return nil, errors.Join(ErrEvidence, err)
	}
	if len(enrollment) > 1 || len(enrollment) == 1 && enrollment[0] == nil {
		return nil, ErrEvidence
	}
	worker := &FieldValueWorker{admission: a, reader: reader, writer: writer, loadDerived: loadDerived, derivedName: derivedName,
		extractor: fieldvalue.Extractor{DigestKeyID: "admission-hmac-sha256:" + hashString(string(secret)), DigestKey: secret, RetainValues: retainValues}}
	if len(enrollment) == 1 {
		worker.enrollment = enrollment[0]
	}
	return worker, nil
}

func (w *FieldValueWorker) routeTables(work fieldValueWork) (string, string, error) {
	scope := fieldvalue.Scope{Tenant: work.Collection.TenantID, Namespace: w.admission.namespace, Collection: work.Collection.CollectionID}
	derivedTable := w.derivedName
	var err error
	if routed, ok := w.writer.(fieldValueSnapshotWriter); ok {
		derivedTable, err = routed.SnapshotTable(scope)
	}
	if err != nil {
		return "", "", err
	}
	postingTable := ""
	if routed, ok := w.writer.(fieldValuePostingSnapshotWriter); ok {
		postingTable, err = routed.PostingSnapshotTable(scope)
	}
	if err != nil || postingTable == "" {
		return "", "", errors.Join(ErrEvidence, err)
	}
	return derivedTable, postingTable, nil
}

func (w *FieldValueWorker) auditGenerationPage(ctx context.Context, after string, limit int) (string, error) {
	page, next, err := w.admission.fieldValueGenerationPage(ctx, after, limit)
	if err != nil {
		return after, err
	}
	for _, work := range page {
		derivedTable, postingTable, routeErr := w.routeTables(work)
		if routeErr != nil {
			return after, routeErr
		}
		if routeErr = w.admission.requestFieldValueGenerationRebuild(ctx, work, derivedTable, postingTable); routeErr != nil {
			return after, routeErr
		}
	}
	return next, nil
}

type fieldValueRawRecord struct {
	ID, Proof string
	Revision  int64
	Deleted   bool
	Raw       []byte
}

func (w *FieldValueWorker) readBackfillPageGlobal(ctx context.Context, cut QueryCut, job fieldValueJob) (records []fieldValueRawRecord, next string, exhausted bool, resultErr error) {
	snapshot := job.Snapshot
	if snapshot.SnapshotID == 0 {
		return nil, job.Cursor, true, nil
	}
	use, err := w.reader.beginCutExecution(ctx, cut)
	if err != nil {
		return nil, "", false, err
	}
	defer func() { resultErr = errors.Join(resultErr, w.reader.finishCutExecution(cut, use)) }()
	db, release, err := w.reader.queryDB(ctx, cut.tenant)
	if err != nil {
		return nil, "", false, err
	}
	defer func() { release(resultErr == nil) }()
	rows, err := db.QueryContext(ctx, `SELECT record_id,revision,content_hash,raw_bytes
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=?
AND NOT deleted AND record_id>? ORDER BY record_id LIMIT ?`, snapshot.MetadataLocation, snapshot.SnapshotID,
		cut.tenant, cutCollection(cut), job.Cursor, fieldValueBackfillPageRecords+1)
	if err != nil {
		return nil, "", false, err
	}
	defer rows.Close()
	bytes := 0
	for rows.Next() {
		var record fieldValueRawRecord
		if err = rows.Scan(&record.ID, &record.Revision, &record.Proof, &record.Raw); err != nil {
			return nil, "", false, err
		}
		if len(records) == fieldValueBackfillPageRecords {
			return records, records[len(records)-1].ID, false, nil
		}
		if bytes+len(record.Raw) > fieldValueBackfillPageBytes {
			if len(records) == 0 {
				return nil, "", false, ErrQueryBudget
			}
			return records, records[len(records)-1].ID, false, nil
		}
		bytes += len(record.Raw)
		records = append(records, record)
	}
	if err = rows.Err(); err != nil {
		return nil, "", false, err
	}
	if len(records) > 0 {
		next = records[len(records)-1].ID
	} else {
		next = job.Cursor
	}
	return records, next, true, nil
}

func nativeFieldValueRecord(record schemacatalog.InferenceRecord) (fieldValueRawRecord, error) {
	revisionText, proof, ok := strings.Cut(record.Version, ":")
	revision, err := strconv.ParseInt(revisionText, 10, 64)
	if !ok || err != nil || revision < 1 || len(proof) != 64 || hashString(string(record.Raw)) != proof {
		return fieldValueRawRecord{}, ErrEvidence
	}
	return fieldValueRawRecord{ID: record.ID, Revision: revision, Proof: proof, Raw: record.Raw}, nil
}

func (w *FieldValueWorker) inventorySnapshot(cut QueryCut, collection jsonprofile.Collection) *schemaSnapshot {
	return &schemaSnapshot{reader: w.reader, cut: cut, collection: collection, inventoryOwner: fieldValueInventoryOwner}
}

// readBackfillPage uses the same durable immutable-file inventory as schema
// inference. Supported Iceberg layouts therefore page one native Parquet file by
// an opaque physical cursor instead of globally sorting the full collection for
// every 128-record derived write. Unsupported layouts retain the exact legacy
// reader; traversal choice is persisted in the protected job descriptor.
func (w *FieldValueWorker) readBackfillPage(ctx context.Context, cut QueryCut, work fieldValueWork, job fieldValueJob) (records []fieldValueRawRecord, next fieldValueJob, exhausted bool, resultErr error) {
	next = job
	if next.Traversal == "" && next.Cursor != "" {
		// Jobs created before traversal was explicit used a global record-ID
		// cursor. Finish them on that exact path rather than reinterpret progress.
		next.Traversal = "global_record_id_v1"
	}
	if next.Traversal == "" {
		snapshot := w.inventorySnapshot(cut, work.Collection)
		inventory, supported, err := snapshot.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), func(schemacatalog.SourceUnit) (bool, error) { return false, nil })
		if err != nil {
			return nil, next, false, err
		}
		if supported {
			if inventory == nil {
				return nil, next, false, ErrEvidence
			}
			next.Traversal = "native_units_v1"
		} else {
			next.Traversal = "global_record_id_v1"
		}
	}
	if next.Traversal == "global_record_id_v1" {
		var cursor string
		records, cursor, exhausted, resultErr = w.readBackfillPageGlobal(ctx, cut, next)
		next.Cursor = cursor
		return records, next, exhausted, resultErr
	}

	snapshot := w.inventorySnapshot(cut, work.Collection)
	inventory, supported, err := snapshot.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), func(schemacatalog.SourceUnit) (bool, error) { return false, nil })
	if err != nil {
		return nil, next, false, err
	}
	if !supported || inventory == nil || next.Unit > inventory.Count() {
		return nil, next, false, ErrEvidence
	}
	if next.Unit == inventory.Count() {
		return nil, next, true, nil
	}
	unit, err := inventory.Unit(ctx, next.Unit)
	if err != nil {
		return nil, next, false, err
	}
	page, err := snapshot.UnitPage(ctx, unit, next.Cursor, fieldValueBackfillPageRecords)
	if err != nil {
		return nil, next, false, err
	}
	if len(page.Records) > fieldValueBackfillPageRecords || len(page.Records) == 0 && !page.Done || len(page.Cursor) > 4096 || !page.Done && (page.Cursor == "" || page.Cursor == next.Cursor) {
		return nil, next, false, ErrEvidence
	}
	records = make([]fieldValueRawRecord, 0, len(page.Records))
	for _, record := range page.Records {
		converted, convertErr := nativeFieldValueRecord(record)
		if convertErr != nil {
			return nil, next, false, convertErr
		}
		records = append(records, converted)
	}
	next.Cursor = page.Cursor
	if page.Done {
		next.Unit++
		next.Cursor = ""
	}
	return records, next, next.Unit == inventory.Count(), nil
}

func cutCollection(cut QueryCut) string {
	for collection := range cut.tables {
		return collection
	}
	return ""
}

func (w *FieldValueWorker) readChanges(ctx context.Context, cut QueryCut, job fieldValueJob) (records []fieldValueRawRecord, resultErr error) {
	if len(job.Changes) == 0 {
		return nil, nil
	}
	snapshot := job.Snapshot
	if snapshot.SnapshotID == 0 {
		return nil, ErrQueryVisibility
	}
	use, err := w.reader.beginCutExecution(ctx, cut)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, w.reader.finishCutExecution(cut, use)) }()
	db, release, err := w.reader.queryDB(ctx, cut.tenant)
	if err != nil {
		return nil, err
	}
	defer func() { release(resultErr == nil) }()
	args := []any{snapshot.MetadataLocation, snapshot.SnapshotID, cut.tenant, cutCollection(cut)}
	for _, change := range job.Changes {
		args = append(args, change.RecordID)
	}
	rows, err := db.QueryContext(ctx, `SELECT record_id,revision,deleted,content_hash,raw_bytes
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND record_id IN (`+
		strings.TrimSuffix(strings.Repeat("?,", len(job.Changes)), ",")+`)`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	byID := map[string]fieldValueRawRecord{}
	for rows.Next() {
		var record fieldValueRawRecord
		if err = rows.Scan(&record.ID, &record.Revision, &record.Deleted, &record.Proof, &record.Raw); err != nil {
			return nil, err
		}
		byID[record.ID] = record
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	for _, change := range job.Changes {
		record, ok := byID[change.RecordID]
		if !ok || record.Revision < change.Revision || record.Proof == "" {
			return nil, ErrQueryVisibility
		}
		if len(job.AddedFields) > 0 && (record.Revision != change.Revision || record.Deleted != change.Deleted) {
			return nil, ErrQueryVisibility
		}
		records = append(records, record)
	}
	return records, nil
}

func (w *FieldValueWorker) makeBatch(work fieldValueWork, job fieldValueJob, records []fieldValueRawRecord, catalog *fieldvalue.Catalog) (fieldvalue.WriteBatch, error) {
	scope := fieldvalue.Scope{Tenant: work.Collection.TenantID, Namespace: w.admission.namespace, Collection: work.Collection.CollectionID}
	batch := fieldvalue.WriteBatch{Scope: scope, Source: job.source(), Records: make([]fieldvalue.RecordMutation, 0, len(records))}
	for _, raw := range records {
		mutation := fieldvalue.RecordMutation{RecordID: raw.ID, Revision: raw.Revision, ContentProof: raw.Proof, Deleted: raw.Deleted}
		if !raw.Deleted {
			record := fieldvalue.Record{Scope: scope, ID: raw.ID, Revision: raw.Revision,
				ContentProof: raw.Proof, Source: batch.Source, JSON: raw.Raw}
			var occurrences []fieldvalue.Occurrence
			var err error
			if catalog != nil {
				occurrences, err = w.extractor.ExtractSelected(*catalog, record)
			} else {
				occurrences, err = w.extractor.ExtractDynamic(record)
			}
			if err != nil {
				return fieldvalue.WriteBatch{}, err
			}
			mutation.Occurrences = occurrences
		}
		batch.Records = append(batch.Records, mutation)
	}
	if len(batch.Records) > 0 && !batch.Valid() {
		return fieldvalue.WriteBatch{}, fieldvalue.ErrInvalid
	}
	return batch, nil
}

// bulkBackfillUnit stages and commits one exact native source-file unit. It
// deliberately does not checkpoint local scratch: before commit it is disposable;
// after commit ApplyBulkUnit is idempotent, so an unknown outcome safely replays
// the same immutable unit before the durable PostgreSQL cursor advances.
func (w *FieldValueWorker) bulkBackfillUnit(ctx context.Context, cut QueryCut, work fieldValueWork, job fieldValueJob,
	summary jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, derivedTable, postingTable string) (fieldValueJob, bool, bool, error) {
	next := job
	bulkWriter, ok := w.writer.(fieldValueBulkUnitWriter)
	if !ok || w.enrollment == nil || next.Traversal == "global_record_id_v1" || next.Cursor != "" {
		return next, false, false, nil
	}
	snapshot := w.inventorySnapshot(cut, work.Collection)
	inventory, supported, err := snapshot.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), func(schemacatalog.SourceUnit) (bool, error) { return false, nil })
	if err != nil {
		return next, true, false, err
	}
	if !supported {
		return next, false, false, nil
	}
	if inventory == nil || next.Unit > inventory.Count() {
		return next, true, false, ErrEvidence
	}
	next.Traversal = "native_units_v1"
	if next.Unit == inventory.Count() {
		return next, true, true, nil
	}
	unit, err := inventory.Unit(ctx, next.Unit)
	if err != nil {
		return next, true, false, err
	}
	parent, err := os.MkdirTemp("", "constructdb-field-value-unit-*")
	if err != nil {
		return next, true, false, err
	}
	defer os.RemoveAll(parent)
	planDir := filepath.Join(parent, "plan")
	plan, err := prepareFieldValueUnitPlan(ctx, planDir, w.admission.namespace, summary, signatures, job.source(), unit,
		w.extractor, FieldValueBulkOptions{}, func(streamCtx context.Context, yield func(fieldValueBulkRecord) error) error {
			cursor := ""
			for {
				page, pageErr := snapshot.UnitPage(streamCtx, unit, cursor, schemacatalog.InferencePageRecords)
				if pageErr != nil {
					return pageErr
				}
				if len(page.Records) == 0 && !page.Done || !page.Done && (page.Cursor == "" || page.Cursor == cursor) {
					return ErrEvidence
				}
				for _, record := range page.Records {
					converted, convertErr := nativeFieldValueRecord(record)
					if convertErr != nil {
						return convertErr
					}
					if yieldErr := yield(fieldValueBulkRecord{ID: converted.ID, Revision: converted.Revision,
						Deleted: converted.Deleted, Raw: converted.Raw, Proof: converted.Proof}); yieldErr != nil {
						return yieldErr
					}
				}
				cursor = page.Cursor
				if page.Done {
					return nil
				}
			}
		})
	if err != nil {
		return next, true, false, withBackgroundStage("field_value_unit_stage", err)
	}
	var result FieldValueBulkPublishResult
	err = w.withWrites(ctx, []string{derivedTable, postingTable}, func() error {
		var publishErr error
		result, publishErr = bulkWriter.ApplyBulkUnit(ctx, planDir, !job.Cleared)
		return publishErr
	})
	if err != nil {
		return next, true, false, withBackgroundStage("field_value_unit_publish", err)
	}
	if result.IndexedRecords != plan.IndexedRecords || result.SourceRecords != plan.SourceRecords ||
		result.OccurrenceRows != plan.OccurrenceRows || result.PostingRows != plan.PostingRows {
		return next, true, false, ErrEvidence
	}
	next.Cleared = true
	next.Derivation = fieldValueBulkSourceUnit
	next.Unit++
	next.IndexedRecords += result.IndexedRecords
	return next, true, next.Unit == inventory.Count(), nil
}

// bulkBackfillGroup is the volume path. It extracts up to one million records
// from at most 128 immutable source files and 256 MiB of compressed source Parquet
// into final Iceberg bucket files, then registers the whole group in one snapshot
// per derived table. It is restricted
// to never-published coverage; rebuild of an already visible generation remains
// a separate V9 replacement concern rather than silently appending duplicates.
func selectFieldValueGroup(ctx context.Context, inventory schemacatalog.UnitInventory, start int) ([]schemacatalog.SourceUnit, error) {
	if inventory == nil || start < 0 || start >= inventory.Count() {
		return nil, ErrEvidence
	}
	units := make([]schemacatalog.SourceUnit, 0, fieldValueGroupMaxUnits)
	var records, sourceBytes int64
	for at := start; at < inventory.Count() && len(units) < fieldValueGroupMaxUnits; at++ {
		unit, err := inventory.Unit(ctx, at)
		if err != nil {
			return nil, err
		}
		if unit.MaxRecords < 0 || unit.MaxBytes < 0 {
			return nil, ErrEvidence
		}
		// Always admit one immutable unit so a single large source object cannot
		// permanently stall the queue. Subsequent units must fit every physical
		// bound; unknown byte sizes retain the independent record/file limits.
		if len(units) > 0 && (records+unit.MaxRecords > fieldValueGroupMaxRecords ||
			unit.MaxBytes > 0 && sourceBytes+unit.MaxBytes > fieldValueGroupMaxBytes) {
			break
		}
		units = append(units, unit)
		records += unit.MaxRecords
		sourceBytes += unit.MaxBytes
	}
	if len(units) == 0 {
		return nil, ErrEvidence
	}
	return units, nil
}

func fieldValueGroupEligible(work fieldValueWork, job fieldValueJob) bool {
	return (work.Coverage == "missing" || job.Cleared && job.Derivation == fieldValueBulkSourceGroup) &&
		job.Traversal != "global_record_id_v1" && job.Cursor == ""
}

// Clear a previously published scope in a separate transaction before native
// group registration. Its prior coverage still points to the old immutable
// pair. A lost reset reply replays only the reset, and a saved checkpoint
// authorizes append-only registration without re-running the expensive delete.
func (w *FieldValueWorker) startFieldValueGroupReplacement(ctx context.Context, cut QueryCut, work fieldValueWork, job fieldValueJob, derived, posting string) (bool, error) {
	expansion := len(job.AddedFields) > 0
	if _, ok := w.writer.(fieldValueBulkGroupWriter); !ok || w.enrollment == nil ||
		!work.Backfill && (!expansion || !job.ChangesDone) ||
		work.Coverage == "missing" || job.Cleared || job.Derivation != "" || job.Traversal != "" {
		return false, nil
	}
	snapshot := w.inventorySnapshot(cut, work.Collection)
	_, supported, err := snapshot.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), func(schemacatalog.SourceUnit) (bool, error) { return false, nil })
	if err != nil {
		return false, err
	}
	if !supported {
		if expansion {
			return true, w.restartFieldValueRebuild(ctx, work, job)
		}
		return false, nil
	}
	until, err := w.extendFieldValueGroupLease(ctx, work)
	if err != nil {
		return true, err
	}
	resetCtx, cancel := context.WithDeadline(ctx, until.Add(-time.Second))
	defer cancel()
	scope := fieldvalue.Scope{Tenant: work.Collection.TenantID, Namespace: w.admission.namespace, Collection: work.Collection.CollectionID}
	err = w.withWrites(resetCtx, []string{derived, posting}, func() error {
		if expansion {
			writer, ok := w.writer.(fieldValueExpansionWriter)
			if !ok {
				return ErrEvidence
			}
			// Earlier eligibility can leave historical rows for an uncovered
			// path. Clear just the addition before its first immutable append.
			return writer.resetFields(resetCtx, scope, job.AddedFields)
		}
		return w.writer.ResetScope(resetCtx, scope)
	})
	if err != nil {
		return true, withBackgroundStage("field_value_replacement_reset", err)
	}
	next := job
	next.Cleared, next.Derivation, next.Traversal = true, fieldValueBulkSourceGroup, "native_units_v1"
	return true, w.checkpoint(ctx, work, job, next)
}

func (w *FieldValueWorker) extendFieldValueGroupLease(ctx context.Context, work fieldValueWork) (time.Time, error) {
	var until time.Time
	err := w.admission.control.QueryRowContext(ctx, `UPDATE lake_admission.field_value_work
SET lease_until=clock_timestamp()+interval '10 minutes' WHERE namespace=$1 AND scope=$2
AND attempt=$3 AND job_generation=$4 AND lease_until>clock_timestamp()
RETURNING lease_until`, w.admission.namespace, work.Scope, work.Attempt, work.Generation).Scan(&until)
	if errors.Is(err, sql.ErrNoRows) {
		return until, ErrConflict
	}
	return until, err
}

func (w *FieldValueWorker) bulkBackfillGroup(ctx context.Context, cut QueryCut, work fieldValueWork, job fieldValueJob,
	summary jsonprofile.Summary, signatures []jsonprofile.DiscoverySignature, derivedTable, postingTable string) (fieldValueJob, bool, bool, error) {
	next := job
	bulkWriter, ok := w.writer.(fieldValueBulkGroupWriter)
	if !ok || w.enrollment == nil || !fieldValueGroupEligible(work, next) {
		return next, false, false, nil
	}
	if next.Derivation != "" && next.Derivation != fieldValueBulkSourceGroup {
		return next, true, false, ErrEvidence
	}
	snapshot := w.inventorySnapshot(cut, work.Collection)
	inventory, supported, err := snapshot.PrepareUnitInventory(ctx, jsonprofile.DefaultLimits(), func(schemacatalog.SourceUnit) (bool, error) { return false, nil })
	if err != nil {
		return next, true, false, err
	}
	if !supported {
		return next, false, false, nil
	}
	if inventory == nil || next.Unit > inventory.Count() {
		return next, true, false, ErrEvidence
	}
	next.Traversal = "native_units_v1"
	if next.Unit == inventory.Count() {
		return next, true, true, nil
	}
	units, err := selectFieldValueGroup(ctx, inventory, next.Unit)
	if err != nil {
		return next, true, false, err
	}
	// A bounded group can legitimately run longer than the ordinary small-page
	// turn. Extend only this exact attempt; a crash remains reclaimable.
	leaseUntil, err := w.extendFieldValueGroupLease(ctx, work)
	if err != nil {
		return next, true, false, err
	}
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return next, true, false, ErrQueryBudget
	}
	// openFieldValueJob built the in-memory cut from the original short claim.
	// The durable pin already protects this exact immutable source snapshot for
	// the job's lifetime. Rebuild only the cut's local execution deadline from
	// the newly fenced lease; do not recapture latest catalog state.
	cut = w.admission.fieldValueCut(w.reader, work, job, leaseUntil, deadline)
	snapshot.cut = cut
	parent, err := os.MkdirTemp("", "constructdb-field-value-group-*")
	if err != nil {
		return next, true, false, err
	}
	defer os.RemoveAll(parent)
	planDir := filepath.Join(parent, "plan")
	occurrenceBuckets, postingBuckets := bulkWriter.BulkPartitionCounts()
	if postingBuckets != min(occurrenceBuckets*2, 1024) {
		return next, true, false, ErrEvidence
	}
	options := FieldValueBulkOptions{orderParents: job.OrderParents}
	if len(job.AddedFields) > 0 {
		var selected []jsonprofile.DiscoverySignature
		for _, signature := range signatures {
			if _, found := slices.BinarySearch(job.AddedFields, signature.FieldID); found {
				selected = append(selected, signature)
			}
		}
		signatures = selected
		options.groupJob = job.Pin
	}
	plan, err := prepareFieldValueGroupPlan(ctx, planDir, w.admission.namespace, summary, signatures, job.source(), units,
		w.extractor, occurrenceBuckets, options, func(streamCtx context.Context, unit schemacatalog.SourceUnit, yield func(fieldValueBulkRecord) error) error {
			cursor := ""
			for {
				page, pageErr := snapshot.UnitPage(streamCtx, unit, cursor, schemacatalog.InferencePageRecords)
				if pageErr != nil {
					return pageErr
				}
				if len(page.Records) == 0 && !page.Done || !page.Done && (page.Cursor == "" || page.Cursor == cursor) {
					return ErrEvidence
				}
				for _, record := range page.Records {
					converted, convertErr := nativeFieldValueRecord(record)
					if convertErr != nil {
						return convertErr
					}
					if yieldErr := yield(fieldValueBulkRecord{ID: converted.ID, Revision: converted.Revision,
						Deleted: converted.Deleted, Raw: converted.Raw, Proof: converted.Proof}); yieldErr != nil {
						return yieldErr
					}
				}
				cursor = page.Cursor
				if page.Done {
					return nil
				}
			}
		})
	if err != nil {
		return next, true, false, withBackgroundStage("field_value_group_stage", err)
	}
	if len(job.AddedFields) > 0 && !slices.Equal(plan.SelectedFieldIDs, job.AddedFields) {
		return next, true, false, ErrEvidence
	}
	var result FieldValueBulkPublishResult
	publishStarted := time.Now()
	err = w.withWrites(ctx, []string{derivedTable, postingTable}, func() error {
		var publishErr error
		result, publishErr = bulkWriter.ApplyBulkGroup(ctx, planDir)
		return publishErr
	})
	publishEvent := FieldValuePhaseEvent{
		Phase:          "group_publish",
		Success:        err == nil,
		Elapsed:        time.Since(publishStarted),
		Units:          len(units),
		SourceRecords:  plan.SourceRecords,
		IndexedRecords: plan.IndexedRecords,
		OccurrenceRows: plan.OccurrenceRows,
		PostingRows:    plan.PostingRows,
		OutputFiles:    len(plan.OccurrenceFiles) + len(plan.PostingFiles),
	}
	for _, unit := range units {
		publishEvent.DeclaredSourceRecords += unit.MaxRecords
		publishEvent.DeclaredSourceBytes += unit.MaxBytes
	}
	for _, file := range plan.OccurrenceFiles {
		publishEvent.OutputBytes += file.FileBytes
	}
	for _, file := range plan.PostingFiles {
		publishEvent.OutputBytes += file.FileBytes
	}
	observeFieldValuePhase(ctx, publishEvent)
	if err != nil {
		return next, true, false, withBackgroundStage("field_value_group_publish", err)
	}
	if result.IndexedRecords != plan.IndexedRecords || result.SourceRecords != plan.SourceRecords ||
		result.OccurrenceRows != plan.OccurrenceRows || result.PostingRows != plan.PostingRows {
		return next, true, false, ErrEvidence
	}
	next.Cleared = true
	next.Derivation = fieldValueBulkSourceGroup
	next.Unit += len(units)
	next.IndexedRecords += result.IndexedRecords
	return next, true, next.Unit == inventory.Count(), nil
}

func sameFieldValueJob(a, b fieldValueJob) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func (w *FieldValueWorker) checkpoint(ctx context.Context, work fieldValueWork, previous, next fieldValueJob) error {
	return w.saveProgress(ctx, work, previous, next, true)
}

// Persist an applied page before counting/loading/publishing coverage. Retaining
// this attempt lets the happy path finish immediately; a failed final handoff
// resumes from durable progress instead of rewriting the same bucket data.
func (w *FieldValueWorker) saveProgress(ctx context.Context, work fieldValueWork, previous, next fieldValueJob, release bool) error {
	if !validFieldValueJob(next) || previous.Generation != next.Generation || previous.Pin != next.Pin || previous.Snapshot.TableUUID != next.Snapshot.TableUUID || previous.Snapshot.SnapshotID != next.Snapshot.SnapshotID {
		return ErrEvidence
	}
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err != nil || current == nil || !sameFieldValueJob(*current, previous) {
		return errors.Join(ErrConflict, err)
	}
	if err = w.admission.checkFieldValuePin(ctx, tx, work, current); err != nil {
		return err
	}
	if err = w.writeFieldValueProgress(ctx, tx, work, next, release); err != nil {
		return err
	}
	return tx.Commit()
}

func (w *FieldValueWorker) writeFieldValueProgress(ctx context.Context, tx *sql.Tx, work fieldValueWork, next fieldValueJob, release bool) error {
	if !validFieldValueJob(next) || next.Generation != work.Generation {
		return ErrEvidence
	}
	wire, _ := json.Marshal(next)
	if len(wire) > maxFieldValueJobBytes {
		return ErrQueryBudget
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET job=$5,job_checksum=$6,lease_until=CASE WHEN $7 THEN '-infinity'::timestamptz ELSE lease_until END,ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_generation=$4`, w.admission.namespace, work.Scope,
		work.Attempt, work.Generation, wire, hashString(string(wire)), release)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	return nil
}

// The publisher already holds its own work, query scope and both shards.
// Never wait for a peer here. Readers may hold peer work while acquiring a
// shard, and publishers can hold the collection parent while acquiring a query
// scope. A second UPDATE of the same peer can also trigger a parent FK check.
// Move both matching descriptors once, skipping busy parents and work rows.
// Reclamation protects skipped snapshots until a later publish or compaction.
func (a *Admission) rebaseFieldValuePeers(ctx context.Context, tx *sql.Tx, publishedScope, derivedTable string, derived TableSnapshot, postingTable string, posting TableSnapshot) error {
	_, err := tx.ExecContext(ctx, `WITH peers AS MATERIALIZED (
 SELECT w.scope FROM lake_admission.field_value_work w
 JOIN lake_admission.collections c USING (namespace,scope)
 WHERE w.namespace=$1 AND w.scope<>$2 AND w.coverage_status='complete'
 AND w.requested=w.completed AND NOT w.backfill_required AND w.job_generation IS NULL
 AND (w.derived_table_name=$3 OR w.posting_table_name=$6)
 FOR KEY SHARE OF c SKIP LOCKED FOR UPDATE OF w SKIP LOCKED
)
UPDATE lake_admission.field_value_work w SET
 derived_table_uuid=CASE WHEN w.derived_table_name=$3 THEN $4 ELSE w.derived_table_uuid END,
 derived_snapshot=CASE WHEN w.derived_table_name=$3 THEN $5 ELSE w.derived_snapshot END,
 posting_table_uuid=CASE WHEN w.posting_table_name=$6 THEN $7 ELSE w.posting_table_uuid END,
 posting_snapshot=CASE WHEN w.posting_table_name=$6 THEN $8 ELSE w.posting_snapshot END
FROM peers WHERE w.namespace=$1 AND w.scope=peers.scope`,
		a.namespace, publishedScope, derivedTable, derived.TableUUID, fmtSnapshot(derived.SnapshotID),
		postingTable, posting.TableUUID, fmtSnapshot(posting.SnapshotID))
	return err
}

func (w *FieldValueWorker) finish(ctx context.Context, work fieldValueWork, stored, completed fieldValueJob,
	derivedTable string, derived TableSnapshot, postingTable string, posting TableSnapshot, catalog *fieldvalue.Catalog) (resultErr error) {
	defer func() {
		if resultErr != nil {
			// Keep the immutable job and any committed bucket output, but release
			// this attempt after a failed publication transaction. A group lease
			// is a crash safeguard, not a ten-minute retry delay. The conditional
			// release cannot undo a successful unknown COMMIT or a newer claim.
			retry, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = w.admission.releaseFieldValueFailure(retry, work, resultErr)
		}
	}()
	if !validFieldValueJob(stored) || !validFieldValueJob(completed) ||
		!work.Backfill && (!completed.PagedChanges || !completed.ChangesDone) ||
		len(completed.AddedFields) > 0 && (work.Backfill || !completed.ExpansionDone || !stored.ExpansionDone || !slices.Equal(stored.AddedFields, completed.AddedFields)) ||
		stored.Generation != completed.Generation || stored.Pin != completed.Pin ||
		stored.Snapshot.TableUUID != completed.Snapshot.TableUUID || stored.Snapshot.SnapshotID != completed.Snapshot.SnapshotID ||
		!identifier.MatchString(derivedTable) || !validSnapshot(derived) ||
		!identifier.MatchString(postingTable) || !validSnapshot(posting) || derivedTable == postingTable {
		return ErrEvidence
	}
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	current, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err != nil || current == nil || !sameFieldValueJob(*current, stored) {
		return errors.Join(ErrConflict, err)
	}
	if err = w.admission.checkFieldValuePin(ctx, tx, work, current); err != nil {
		return err
	}
	var previousFields []byte
	var prior fieldvalue.SourceCut
	if err = tx.QueryRowContext(ctx, `SELECT query_field_coverage,COALESCE(source_table_uuid,''),COALESCE(source_snapshot,''),COALESCE(schema_snapshot_id,0) FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, w.admission.namespace, work.Scope).Scan(&previousFields, &prior.TableUUID, &prior.Snapshot, &prior.SchemaSnapshotID); err != nil {
		return err
	}
	if completed.ExpansionDone && !slices.Equal(completed.AddedFields, addedQueryFields(catalog, previousFields, prior)) {
		return ErrEvidence
	}
	queryFields, err := publishedQueryFields(catalog, work.Backfill || completed.ExpansionDone, previousFields, prior, completed.source())
	if err != nil {
		return err
	}
	physical := []struct {
		table    string
		snapshot TableSnapshot
	}{{derivedTable, derived}, {postingTable, posting}}
	for _, item := range physical {
		if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards
(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,$4)
ON CONFLICT(namespace,table_name) DO NOTHING`, w.admission.namespace, item.table,
			item.snapshot.TableUUID, fmtSnapshot(item.snapshot.SnapshotID)); err != nil {
			return err
		}
		var shardUUID, reclaimState string
		if err = tx.QueryRowContext(ctx, `SELECT table_uuid,reclaim_state FROM lake_admission.field_value_shards
WHERE namespace=$1 AND table_name=$2 FOR UPDATE`, w.admission.namespace, item.table).Scan(&shardUUID, &reclaimState); err != nil {
			return err
		}
		if shardUUID != item.snapshot.TableUUID {
			return ErrEvidence
		}
		if reclaimState != "idle" {
			return ErrBackpressure
		}
	}
	transition, err := w.countTransition(ctx, tx, work, completed, derived)
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_changes
WHERE namespace=$1 AND scope=$2 AND generation<=$3`, w.admission.namespace, work.Scope, completed.Generation); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_changes SET retained_generation=NULL,retained_revision=NULL,retained_deleted=NULL
WHERE namespace=$1 AND scope=$2 AND retained_generation<=$3`, w.admission.namespace, work.Scope, completed.Generation); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity'
WHERE namespace=$1 AND scope=$2 AND token=$3`, w.admission.namespace, work.Scope, stored.Pin); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET
completed=GREATEST(completed,$4),backfill_required=false,coverage_status='complete',
source_table_uuid=$5,source_snapshot=$6,schema_snapshot_id=NULLIF($18::bigint,0),derived_table_name=$7,derived_table_uuid=$8,derived_snapshot=$9,
posting_table_name=$10,posting_table_uuid=$11,posting_snapshot=$12,
posting_content_revision=$12,derived_content_revision=$9,count_transition=$19,
expected_records=$13,indexed_records=$13,extraction_version=$14,normalization_version=$15,digest_key_id=$16,query_field_coverage=$17,
job_generation=NULL,job_pin=NULL,job=NULL,job_checksum=NULL,lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_generation=$4`, w.admission.namespace, work.Scope,
		work.Attempt, completed.Generation, completed.Snapshot.TableUUID, completed.source().Snapshot, derivedTable, derived.TableUUID,
		fmtSnapshot(derived.SnapshotID), postingTable, posting.TableUUID, fmtSnapshot(posting.SnapshotID), completed.IndexedRecords,
		fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion, w.extractor.DigestKeyID, queryFields, completed.Snapshot.SchemaSnapshotID, transition)
	if err != nil {
		return err
	}
	if count, rowsErr := result.RowsAffected(); rowsErr != nil || count != 1 {
		return errors.Join(ErrConflict, rowsErr)
	}
	if err = w.admission.rebaseFieldValuePeers(ctx, tx, work.Scope, derivedTable, derived, postingTable, posting); err != nil {
		return err
	}
	for _, item := range physical {
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.field_value_shards SET
	table_uuid=$3,observed_snapshot=$4,commits_since_reclaim=commits_since_reclaim+1,
	commits_since_compaction=commits_since_compaction+1,
 compaction_due=compaction_due OR (commits_since_compaction+1 >= $5)
	WHERE namespace=$1 AND table_name=$2`,
			w.admission.namespace, item.table, item.snapshot.TableUUID, fmtSnapshot(item.snapshot.SnapshotID),
			fieldValueReclaimThreshold); err != nil {
			return err
		}
	}
	if notifier, ok := w.enrollment.(fieldValueCoverageNotifier); ok {
		coverageRevision, revisionErr := (fieldvalue.CoverageIdentity{
			Source: completed.source(),
			Occurrences: fieldvalue.PhysicalCut{Table: derivedTable, UUID: derived.TableUUID,
				Snapshot: fmtSnapshot(derived.SnapshotID)},
			Postings: fieldvalue.PhysicalCut{Table: postingTable, UUID: posting.TableUUID,
				Snapshot: fmtSnapshot(posting.SnapshotID)},
			ExtractionVersion: fieldvalue.ExtractionVersion, NormalizationVersion: fieldvalue.NormalizationVersion,
			DigestKeyID: w.extractor.DigestKeyID,
		}).Revision()
		if revisionErr != nil {
			return errors.Join(ErrEvidence, revisionErr)
		}
		if err = notifier.FieldValueCoverageReady(ctx, tx, work.Collection, coverageRevision); err != nil {
			return err
		}
	}
	// Projection work is part of occurrence/posting publication, not a schema
	// repository concern. Coalescing it in this same transaction guarantees that
	// every newly complete physical cut eventually receives a replacement
	// membership generation, even when relationship automation is disabled.
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_work(namespace,tenant)
VALUES($1,$2) ON CONFLICT(namespace,tenant) DO UPDATE SET
requested=lake_admission.membership_projection_work.requested+1,
ready_at=LEAST(lake_admission.membership_projection_work.ready_at,clock_timestamp())`,
		w.admission.namespace, work.Collection.TenantID); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, requestCountSummary,
		w.admission.namespace, work.Collection.TenantID); err != nil {
		return err
	}
	if err = w.admission.pruneQueryPins(ctx, tx, work.Scope); err != nil {
		return err
	}
	if err = releaseFieldValueEnrollment(ctx, tx, stored.Pin, w.enrollment); err != nil {
		return err
	}
	return tx.Commit()
}

func (w *FieldValueWorker) withWrites(ctx context.Context, tables []string, write func() error) (resultErr error) {
	tokens, err := w.admission.beginFieldValueWrites(ctx, tables)
	if err != nil {
		return err
	}
	defer func() {
		for i := len(tokens) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, w.admission.finishFieldValueWrite(tables[i], tokens[i]))
		}
	}()
	return write()
}

func fmtSnapshot(id int64) string { return strconv.FormatInt(id, 10) }

// Keep migration and capability checks separate from extraction so a resumed
// job cannot silently change its physical write protocol mid-rebuild.
func (w *FieldValueWorker) reconcileDerivation(ctx context.Context, work fieldValueWork, job fieldValueJob) (handled bool, err error) {
	if !work.Backfill || w.enrollment == nil {
		return false, nil
	}
	_, groupCapable := w.writer.(fieldValueBulkGroupWriter)
	_, bulkCapable := w.writer.(fieldValueBulkUnitWriter)
	// Covered jobs that already published source units must finish on that
	// path. A new covered job can use groups after saving its reset checkpoint.
	if groupCapable && fieldValueGroupEligible(work, job) && job.Derivation == fieldValueBulkSourceUnit {
		if err := w.admission.abandonFieldValueJob(ctx, work, w.enrollment); err != nil {
			return true, err
		}
		return true, ErrConflict
	}
	if job.Derivation == fieldValueBulkSourceGroup && !groupCapable || job.Derivation == fieldValueBulkSourceUnit && !bulkCapable {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, ErrEvidence
	}
	if bulkCapable && job.Derivation == "" && (job.Cleared || job.IndexedRecords > 0 || job.Unit > 0 || job.Cursor != "") {
		// Never mix an interrupted legacy all-field rebuild with selective units.
		if err := w.admission.abandonFieldValueJob(ctx, work, w.enrollment); err != nil {
			return true, err
		}
		return true, ErrConflict
	}
	return false, nil
}

// Step performs at most one bounded unit. Authoritative record admission and
// reads never call this method and therefore never wait for occurrence work.
func (w *FieldValueWorker) Step(ctx context.Context) (worked bool, resultErr error) {
	stage := "field_value_claim"
	stageStarted := time.Now()
	claimed := false
	observeStage := func(success bool) {
		if claimed {
			observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: stage, Success: success, Elapsed: time.Since(stageStarted)})
		}
	}
	setStage := func(next string) {
		observeStage(true)
		stage, stageStarted = next, time.Now()
	}
	defer func() {
		observeStage(resultErr == nil)
		resultErr = withBackgroundStage(stage, resultErr)
	}()
	work, found, err := w.admission.claimFieldValueWork(ctx)
	if err != nil || !found {
		return false, err
	}
	claimed = true
	// A new bound job would otherwise pin the cut and run a private
	// profiler while public inference is still computing the same schema.
	// Defer once before opening it. A wakeup or timeout can proceed even
	// if the public queue remains busy. Retained jobs always resume.
	if _, bound := w.enrollment.(fieldValueEnrollmentBinding); bound && work.SchemaPending {
		setStage("field_value_wait_schema")
		return true, w.admission.waitForFieldSchema(ctx, work, 10*time.Second)
	}
	setStage("field_value_open_job")
	job, cut, err := w.admission.openFieldValueJob(ctx, w.reader, work, w.derivedName)
	if err != nil {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, err
	}
	if job.TableGeneration != w.derivedName {
		// Group operation identities bind the schema catalog. A worker generation
		// change must restart in its virgin physical tables; resuming a legacy or
		// different generation could append duplicate groups under new operation IDs.
		if abandonErr := w.admission.abandonFieldValueJob(context.Background(), work, w.enrollment); abandonErr != nil {
			return true, abandonErr
		}
		return true, ErrConflict
	}
	if work.Backfill && len(job.AddedFields) > 0 {
		// Explicit replacement work supersedes selective expansion. It still
		// needs the full rebuild and must not resume the narrower append cursor.
		return true, w.restartFieldValueRebuild(ctx, work, job)
	}
	setStage("field_value_route")
	scope := fieldvalue.Scope{Tenant: work.Collection.TenantID, Namespace: w.admission.namespace, Collection: work.Collection.CollectionID}
	derivedTable, postingTable, err := w.routeTables(work)
	if err != nil || postingTable == "" {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, errors.Join(ErrEvidence, err)
	}
	if work.Coverage != "missing" && (work.DerivedTable != derivedTable || work.PostingTable != postingTable) {
		if err = w.admission.prepareFieldValueGeneration(ctx, work, derivedTable, postingTable, w.enrollment); err != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
			return true, err
		}
		return true, ErrConflict
	}
	setStage("field_value_ensure_shards")
	if err = w.admission.ensureFieldValueShard(ctx, derivedTable, w.loadDerived); err == nil {
		err = w.admission.ensureFieldValueShard(ctx, postingTable, w.loadDerived)
	}
	if err != nil {
		_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
		return true, err
	}
	var enrollmentSummary jsonprofile.Summary
	var enrollmentSignatures []jsonprofile.DiscoverySignature
	var catalog *fieldvalue.Catalog
	if w.enrollment != nil {
		setStage("field_value_enrollment")
		enrollmentSummary, enrollmentSignatures, err = w.loadEnrollment(ctx, work, job, cut)
		if err == nil {
			enrollmentSignatures = job.enrollmentSignatures(enrollmentSignatures)
			var selected fieldvalue.Catalog
			selected, err = fieldvalue.CatalogFromDiscovery(w.admission.namespace, enrollmentSummary, enrollmentSignatures)
			catalog = &selected
		}
		if err != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
			return true, err
		}
	}
	setStage("field_value_query_coverage")
	if restart, err := w.ensureQueryFieldCoverage(ctx, work, job, catalog); err != nil {
		_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
		return true, err
	} else if restart {
		return true, nil
	}
	setStage("field_value_derivation_mode")
	if handled, err := w.reconcileDerivation(ctx, work, job); handled || err != nil {
		return true, err
	}
	if handled, err := w.startFieldValueGroupReplacement(ctx, cut, work, job, derivedTable, postingTable); handled || err != nil {
		if err != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
		}
		return true, err
	}
	stored := job
	setStage("field_value_derive")
	if work.Backfill {
		next, handled, exhausted, bulkErr := w.bulkBackfillGroup(ctx, cut, work, job, enrollmentSummary, enrollmentSignatures, derivedTable, postingTable)
		if !handled {
			next, handled, exhausted, bulkErr = w.bulkBackfillUnit(ctx, cut, work, job, enrollmentSummary, enrollmentSignatures, derivedTable, postingTable)
		}
		if handled {
			if bulkErr != nil {
				_ = w.admission.releaseFieldValueFailure(context.Background(), work, bulkErr)
				return true, bulkErr
			}
			if !exhausted {
				return true, w.checkpoint(ctx, work, job, next)
			}
			job = next
		} else {
			var records []fieldValueRawRecord
			records, next, exhausted, err = w.readBackfillPage(ctx, cut, work, job)
			if err == nil && len(records) > 0 {
				var batch fieldvalue.WriteBatch
				batch, err = w.makeBatch(work, job, records, catalog)
				if err == nil {
					err = w.withWrites(ctx, []string{derivedTable, postingTable}, func() error {
						if atomic, ok := w.writer.(fieldValueAtomicRebuildWriter); !job.Cleared && ok {
							return atomic.ApplyRebuildStart(ctx, batch)
						}
						if !job.Cleared {
							if resetErr := w.writer.ResetScope(ctx, scope); resetErr != nil {
								return resetErr
							}
						}
						return w.writer.Apply(ctx, batch)
					})
				}
			}
			if err == nil && !job.Cleared && len(records) == 0 {
				err = w.withWrites(ctx, []string{derivedTable, postingTable}, func() error { return w.writer.ResetScope(ctx, scope) })
			}
			if err != nil {
				_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
				return true, err
			}
			next.Cleared = true
			next.IndexedRecords += int64(len(records))
			if !exhausted {
				return true, w.checkpoint(ctx, work, job, next)
			}
			job = next
		}
	} else if !job.ChangesDone {
		setStage("field_value_read_changes")
		records, readErr := w.readChanges(ctx, cut, job)
		if readErr != nil {
			if errors.Is(readErr, ErrQueryVisibility) {
				_ = w.admission.abandonFieldValueJob(context.Background(), work, w.enrollment)
			} else {
				_ = w.admission.releaseFieldValueFailure(context.Background(), work, readErr)
			}
			return true, readErr
		}
		if len(records) > 0 {
			setStage("field_value_incremental_extract")
			batch, batchErr := w.makeBatch(work, job, records, fieldValueDeltaCatalog(catalog, job.AddedFields))
			if batchErr != nil {
				_ = w.admission.releaseFieldValueFailure(context.Background(), work, batchErr)
				return true, batchErr
			}
			setStage("field_value_incremental_replace")
			writeErr := w.withWrites(ctx, []string{derivedTable, postingTable}, func() error { return w.writer.Apply(ctx, batch) })
			if err = writeErr; err != nil {
				_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
				return true, err
			}
		}
		setStage("field_value_change_checkpoint")
		next, pageErr := w.nextChangePage(ctx, work, job)
		if pageErr != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, pageErr)
			return true, pageErr
		}
		if !next.ChangesDone || len(next.AddedFields) > 0 {
			return true, w.checkpoint(ctx, work, job, next)
		}
		job = next
	}
	if len(job.AddedFields) > 0 && !job.ExpansionDone {
		setStage("field_value_expand")
		next, handled, exhausted, expandErr := w.bulkBackfillGroup(ctx, cut, work, job, enrollmentSummary, enrollmentSignatures, derivedTable, postingTable)
		if !handled && expandErr == nil {
			expandErr = ErrEvidence
		}
		if expandErr != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, expandErr)
			return true, expandErr
		}
		if !exhausted {
			return true, w.checkpoint(ctx, work, job, next)
		}
		next.ExpansionDone = true
		job = next
	}
	if !sameFieldValueJob(stored, job) {
		setStage("field_value_final_checkpoint")
		if err = w.saveProgress(ctx, work, stored, job, false); err != nil {
			_ = w.admission.releaseFieldValueFailure(context.Background(), work, err)
			return true, err
		}
		stored = job
	}
	// The population count belongs to the same immutable source. It does not
	// prove incremental completeness: every frozen change page must finish first.
	setStage("field_value_source_count")
	count, err := w.countSource(ctx, cut, job)
	if err != nil {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, err
	}
	setStage("field_value_population_check")
	if (work.Backfill || job.ExpansionDone) && job.IndexedRecords != count || w.enrollment != nil && enrollmentSummary.RecordsSeen != count {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, ErrEvidence
	}
	job.IndexedRecords = count
	// A large scan can leave a full native object cache behind. Release
	// this worker's private engine before finish wakes membership and
	// counts. Retain reuse between pages of the same job.
	if count > fieldValueGroupMaxRecords {
		if lake, ok := w.writer.(*FieldValueLake); ok && lake.sessions != nil {
			lake.sessions.close()
		}
	}
	setStage("field_value_load_outputs")
	derived, err := w.loadDerived(ctx, derivedTable)
	if err != nil {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, err
	}
	posting, err := w.loadDerived(ctx, postingTable)
	if err != nil {
		_ = w.admission.releaseFieldValueWork(context.Background(), work, time.Second)
		return true, err
	}
	setStage("field_value_finish")
	return true, w.finish(ctx, work, stored, job, derivedTable, derived, postingTable, posting, catalog)
}

func fieldValueRetryDelay(err error) time.Duration {
	// A field-value generation cannot start until the corresponding schema
	// generation is published. Large collection scans can legitimately take
	// minutes, so avoid repeatedly claiming all dependent work while that
	// prerequisite is still unavailable.
	if errors.Is(err, schemacatalog.ErrNotFound) || errors.Is(err, schemacatalog.ErrNotReady) {
		return time.Minute
	}
	if errors.Is(err, ErrBackpressure) || errors.Is(err, ErrConflict) {
		return 10 * time.Millisecond
	}
	return time.Second
}

func (w *FieldValueWorker) countSource(ctx context.Context, cut QueryCut, job fieldValueJob) (count int64, resultErr error) {
	if job.Snapshot.SnapshotID == 0 {
		return 0, nil
	}
	if job.LivePopulation != nil {
		return *job.LivePopulation, nil
	}
	use, err := w.reader.beginCutExecution(ctx, cut)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, w.reader.finishCutExecution(cut, use)) }()
	db, release, err := w.reader.queryDB(ctx, cut.tenant)
	if err != nil {
		return 0, err
	}
	defer func() { release(resultErr == nil) }()
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)
WHERE tenant_id=? AND collection_id=? AND NOT deleted`, job.Snapshot.MetadataLocation, job.Snapshot.SnapshotID,
		cut.tenant, cutCollection(cut)).Scan(&count)
	return count, err
}

// Run adopts pre-existing collections in bounded pages and continuously consumes
// scheduled occurrence work. Publication enrolls new collections transactionally;
// the adoption pass exists for upgrades and is therefore audited periodically
// after reaching the end rather than rescanning the catalog on every idle poll.
func (w *FieldValueWorker) Run(ctx context.Context, poll time.Duration, observe func(error)) error {
	return w.RunWithTurnTimeout(ctx, poll, time.Minute, observe)
}

func reportableFieldValueError(err error) bool {
	// A paged immutable inventory intentionally returns ErrPending after making
	// durable bounded progress. It is scheduler flow control, not an operation
	// failure and must not pollute failure telemetry.
	return err != nil && !errors.Is(err, schemacatalog.ErrPending)
}

func (w *FieldValueWorker) RunWithTurnTimeout(ctx context.Context, poll, turnTimeout time.Duration, observe func(error)) error {
	if poll < 10*time.Millisecond || poll > time.Minute {
		return ErrQueryBudget
	}
	if turnTimeout < time.Minute || turnTimeout > 30*time.Minute {
		return ErrQueryBudget
	}
	// Match the raw publisher's existing per-loop ownership. Never retain an
	// engine on the shared adapter or across an unsuccessful worker turn.
	worker, sessions := w.publicationSessionWorker()
	w = worker
	defer sessions.close()
	var adoptAfter string
	var generationAfter string
	var nextAdopt time.Time
	var nextGenerationAudit time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !time.Now().Before(nextAdopt) {
			next, err := w.admission.adoptFieldValueWork(ctx, adoptAfter, 100)
			if err != nil {
				if observe != nil {
					observe(err)
				}
				nextAdopt = time.Now().Add(poll)
			} else if next == "" {
				adoptAfter = ""
				nextAdopt = time.Now().Add(time.Minute)
			} else {
				adoptAfter = next
			}
		}
		if !time.Now().Before(nextGenerationAudit) {
			next, err := w.auditGenerationPage(ctx, generationAfter, 100)
			if err != nil {
				if observe != nil {
					observe(err)
				}
				nextGenerationAudit = time.Now().Add(poll)
			} else if next == "" {
				generationAfter = ""
				nextGenerationAudit = time.Now().Add(time.Minute)
			} else {
				generationAfter = next
			}
		}
		turn, cancel := context.WithTimeout(ctx, turnTimeout)
		if binder, ok := w.enrollment.(fieldValueEnrollmentBinding); ok {
			if cleanupErr := binder.PruneFieldValueEnrollments(turn); cleanupErr != nil && observe != nil {
				observe(withBackgroundStage("field_value_enrollment_cleanup", cleanupErr))
			}
		}
		worked, err := w.Step(turn)
		cancel()
		if err != nil {
			sessions.close()
		}
		if reportableFieldValueError(err) && observe != nil {
			observe(err)
		}
		if worked && err == nil {
			continue
		}
		timer := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
