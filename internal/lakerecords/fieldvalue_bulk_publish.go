package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"jsonstorage/internal/fieldvalue"
)

const (
	fieldValueOccurrenceColumns = "tenant,namespace,collection,field_id,record_id,record_revision,content_proof,table_uuid,source_snapshot,value_type,value_digest,digest_key_id,canonical_value,array_field_lineage,array_ordinal_lineage,lineage_depth,occurrence_count,extraction_version,normalization_version,known_noise"
	fieldValuePostingColumns    = "tenant,namespace,collection,field_id,record_id,record_revision,value_type,value_digest,digest_key_id,occurrence_count,extraction_version,normalization_version"
)

type FieldValueBulkPublishResult struct {
	ManifestDigest string `json:"manifest_digest"`
	SourceRecords  int64  `json:"source_records"`
	IndexedRecords int64  `json:"indexed_records"`
	OccurrenceRows int64  `json:"occurrence_rows"`
	PostingRows    int64  `json:"posting_rows"`
}

// ApplyBulkGroup registers a bounded group of final, bucket-conforming files.
// It performs no DELETE, INSERT, or full-table validation query. The operation
// identity is deterministic, so a lost successful response is replayed by the
// catalog registrar before the PostgreSQL unit cursor can advance.
func (l *FieldValueLake) ApplyBulkGroup(ctx context.Context, dir string) (FieldValueBulkPublishResult, error) {
	var out FieldValueBulkPublishResult
	if l.load == nil || l.register == nil {
		return out, ErrEvidence
	}
	plan, manifestDigest, err := LoadFieldValueBulkPlan(ctx, dir)
	if err != nil {
		return out, err
	}
	if plan.BuildKind != fieldValueBulkSourceGroup || plan.OccurrenceBuckets != l.buckets || plan.PostingBuckets != min(l.buckets*2, 1024) {
		return out, fmt.Errorf("%w: field-value direct group", ErrEvidence)
	}
	occurrenceTable, err := l.SnapshotTable(plan.Scope)
	if err != nil {
		return out, err
	}
	postingTable, err := l.PostingSnapshotTable(plan.Scope)
	if err != nil {
		return out, err
	}
	register := func(table, operation string, staged []FieldValueBulkFile) error {
		// Deep plan validation already proves zero files means zero output rows.
		// A nonempty source may contain only excluded/noise fields. Its records
		// still count toward coverage; there is no bucket append to submit.
		if len(staged) == 0 {
			return nil
		}
		before, loadErr := l.load(ctx, table)
		if loadErr != nil {
			return loadErr
		}
		files := make([]BulkRegistrationFile, len(staged))
		for i, file := range staged {
			files[i] = BulkRegistrationFile{Source: filepath.Join(dir, file.Path), Digest: file.SHA256,
				Rows: file.Rows, Bytes: file.FileBytes, Partition: file.Bucket}
		}
		return l.register(ctx, table, before, operation, files)
	}
	if err = register(occurrenceTable, plan.Operation+"_o", plan.OccurrenceFiles); err != nil {
		return out, err
	}
	if err = register(postingTable, plan.Operation+"_p", plan.PostingFiles); err != nil {
		return out, err
	}
	return FieldValueBulkPublishResult{ManifestDigest: manifestDigest, SourceRecords: plan.SourceRecords,
		IndexedRecords: plan.IndexedRecords, OccurrenceRows: plan.OccurrenceRows, PostingRows: plan.PostingRows}, nil
}

func fieldValueBulkFilesSource(dir string, segments []FieldValueBulkSegment, selectFile func(FieldValueBulkSegment) FieldValueBulkFile) string {
	files := make([]bulkSnapshotFile, 0, len(segments))
	for _, segment := range segments {
		staged := selectFile(segment)
		if staged.present() {
			files = append(files, bulkSnapshotFile{Path: filepath.Join(dir, staged.Path), Rows: staged.Rows})
		}
	}
	if len(files) == 0 {
		return ""
	}
	return bulkParquetFiles(files)
}

func fieldValueBulkScopeSQL(scope fieldvalue.Scope, alias string) string {
	prefix := ""
	if alias != "" {
		prefix = alias + "."
	}
	return prefix + "tenant=" + bulkSQLLiteral(scope.Tenant) + " AND " +
		prefix + "namespace=" + bulkSQLLiteral(scope.Namespace) + " AND " +
		prefix + "collection=" + bulkSQLLiteral(scope.Collection)
}

func fieldValueBulkSelectedSQL(ids []string, column string) string {
	if len(ids) == 0 {
		return "false"
	}
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = bulkSQLLiteral(id)
	}
	return column + " IN (" + strings.Join(values, ",") + ")"
}

// ApplyBulkRebuild replaces one collection scope from an immutable, deeply
// verified staging plan in one large transaction. Shared occurrence/posting
// tables remain the durable Iceberg authority in production; local files are
// only a restartable transfer image. Coverage publication remains a separate
// control-plane step after the resulting physical snapshots are captured.
func (l *FieldValueLake) ApplyBulkRebuild(ctx context.Context, dir string) (FieldValueBulkPublishResult, error) {
	return l.applyBulkPlan(ctx, dir, fieldValueBulkCompletePopulation, true)
}

// ApplyBulkUnit commits one immutable source-file unit. resetScope is true only
// for the first unit of a rebuild. Later and unknown-outcome retries replace the
// staged record IDs before inserting them, so a crash between the Iceberg commit
// and the PostgreSQL unit checkpoint cannot duplicate derived rows.
func (l *FieldValueLake) ApplyBulkUnit(ctx context.Context, dir string, resetScope bool) (FieldValueBulkPublishResult, error) {
	return l.applyBulkPlan(ctx, dir, fieldValueBulkSourceUnit, resetScope)
}

func (l *FieldValueLake) applyBulkPlan(ctx context.Context, dir, buildKind string, resetScope bool) (FieldValueBulkPublishResult, error) {
	var out FieldValueBulkPublishResult
	plan, manifestDigest, err := LoadFieldValueBulkPlan(ctx, dir)
	if err != nil {
		return out, err
	}
	if plan.BuildKind != buildKind || buildKind == fieldValueBulkCompletePopulation && !resetScope {
		return out, fmt.Errorf("%w: field-value bulk build kind", ErrEvidence)
	}
	table, err := l.physicalTable(plan.Scope)
	if err != nil {
		return out, err
	}
	postingTable, err := l.physicalPostingTable(plan.Scope)
	if err != nil {
		return out, err
	}
	occurrenceSource := fieldValueBulkFilesSource(dir, plan.Segments, func(segment FieldValueBulkSegment) FieldValueBulkFile { return segment.Occurrences })
	postingSource := fieldValueBulkFilesSource(dir, plan.Segments, func(segment FieldValueBulkSegment) FieldValueBulkFile { return segment.Postings })
	db, release, err := l.mutationDB(ctx)
	if err != nil {
		return out, err
	}
	defer release()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	deleteArgs := []any{plan.Scope.Tenant, plan.Scope.Namespace, plan.Scope.Collection}
	if resetScope {
		for _, physical := range []string{table, postingTable} {
			if _, err = tx.ExecContext(ctx, "DELETE FROM "+physical+" WHERE tenant=? AND namespace=? AND collection=?", deleteArgs...); err != nil {
				return out, withBackgroundStage("field_value_reset_scope", err)
			}
		}
	} else if occurrenceSource != "" {
		for _, physical := range []string{table, postingTable} {
			if _, err = tx.ExecContext(ctx, "DELETE FROM "+physical+" WHERE tenant=? AND namespace=? AND collection=? AND record_id IN (SELECT DISTINCT record_id FROM "+occurrenceSource+")", deleteArgs...); err != nil {
				return out, err
			}
		}
	}
	if occurrenceSource != "" {
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+table+" ("+fieldValueOccurrenceColumns+") SELECT "+fieldValueOccurrenceColumns+" FROM "+occurrenceSource); err != nil {
			return out, err
		}
	}
	if postingSource != "" {
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+postingTable+" ("+fieldValuePostingColumns+") SELECT "+fieldValuePostingColumns+" FROM "+postingSource); err != nil {
			return out, err
		}
	}
	scope := fieldValueBulkScopeSQL(plan.Scope, "")
	if buildKind == fieldValueBulkSourceUnit {
		if occurrenceSource == "" {
			scope += " AND false"
		} else {
			scope += " AND record_id IN (SELECT DISTINCT record_id FROM " + occurrenceSource + ")"
		}
	}
	selected := fieldValueBulkSelectedSQL(plan.SelectedFieldIDs, "field_id")
	retainInvalid := "canonical_value IS NOT NULL"
	if plan.RetainValues {
		retainInvalid = "canonical_value IS NULL"
	}
	var occurrenceRows, occurrenceInvalid int64
	occurrenceCheck := `SELECT count(*),count(*) FILTER(WHERE table_uuid<>` + bulkSQLLiteral(plan.Source.TableUUID) +
		` OR source_snapshot<>` + bulkSQLLiteral(plan.Source.Snapshot) + ` OR digest_key_id<>` + bulkSQLLiteral(plan.DigestKeyID) +
		` OR extraction_version<>` + bulkSQLLiteral(fieldvalue.ExtractionVersion) + ` OR normalization_version<>` + bulkSQLLiteral(fieldvalue.NormalizationVersion) +
		` OR length(value_digest)<>64 OR occurrence_count<>1 OR ` + retainInvalid + ` OR NOT (` + selected +
		`) OR TRY_CAST(array_field_lineage AS JSON) IS NULL OR TRY_CAST(array_ordinal_lineage AS JSON) IS NULL` +
		` OR lineage_depth<>json_array_length(TRY_CAST(array_field_lineage AS JSON))` +
		` OR lineage_depth<>json_array_length(TRY_CAST(array_ordinal_lineage AS JSON))) FROM ` + table + ` WHERE ` + scope
	if err = tx.QueryRowContext(ctx, occurrenceCheck).Scan(&occurrenceRows, &occurrenceInvalid); err != nil {
		return out, err
	}
	var postingRows, postingInvalid int64
	postingCheck := `SELECT count(*),count(*) FILTER(WHERE digest_key_id<>` + bulkSQLLiteral(plan.DigestKeyID) +
		` OR extraction_version<>` + bulkSQLLiteral(fieldvalue.ExtractionVersion) + ` OR normalization_version<>` + bulkSQLLiteral(fieldvalue.NormalizationVersion) +
		` OR length(value_digest)<>64 OR occurrence_count<1 OR value_type NOT IN ('string','integer') OR NOT (` + selected +
		`)) FROM ` + postingTable + ` WHERE ` + scope
	if err = tx.QueryRowContext(ctx, postingCheck).Scan(&postingRows, &postingInvalid); err != nil {
		return out, err
	}
	if occurrenceRows != plan.OccurrenceRows || postingRows != plan.PostingRows || occurrenceInvalid != 0 || postingInvalid != 0 {
		return out, fmt.Errorf("%w: bulk field-value physical rows differ", ErrEvidence)
	}
	occurrenceScope := fieldValueBulkScopeSQL(plan.Scope, "o")
	postingScope := fieldValueBulkScopeSQL(plan.Scope, "p")
	if buildKind == fieldValueBulkSourceUnit {
		if occurrenceSource == "" {
			occurrenceScope += " AND false"
			postingScope += " AND false"
		} else {
			unitRecords := "SELECT DISTINCT record_id FROM " + occurrenceSource
			occurrenceScope += " AND o.record_id IN (" + unitRecords + ")"
			postingScope += " AND p.record_id IN (" + unitRecords + ")"
		}
	}
	exactPosting := `WITH expected AS (
 SELECT o.field_id,o.record_id,o.record_revision,o.value_type,o.value_digest,o.digest_key_id,sum(o.occurrence_count)::BIGINT occurrence_count,
        o.extraction_version,o.normalization_version
 FROM ` + table + ` o WHERE ` + occurrenceScope + ` AND NOT o.known_noise AND o.value_type IN ('string','integer') GROUP BY ALL
), actual AS (
 SELECT p.field_id,p.record_id,p.record_revision,p.value_type,p.value_digest,p.digest_key_id,p.occurrence_count,p.extraction_version,p.normalization_version
 FROM ` + postingTable + ` p WHERE ` + postingScope + `
)
SELECT (SELECT count(*) FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)),
       (SELECT count(*) FROM (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))`
	var missingPostings, extraPostings int64
	if err = tx.QueryRowContext(ctx, exactPosting).Scan(&missingPostings, &extraPostings); err != nil {
		return out, err
	}
	if missingPostings != 0 || extraPostings != 0 {
		return out, fmt.Errorf("%w: postings do not exactly match occurrences", ErrEvidence)
	}
	if err = tx.Commit(); err != nil {
		return out, errors.Join(ErrUnknown, err)
	}
	return FieldValueBulkPublishResult{ManifestDigest: manifestDigest, SourceRecords: plan.SourceRecords,
		IndexedRecords: plan.IndexedRecords, OccurrenceRows: plan.OccurrenceRows, PostingRows: plan.PostingRows}, nil
}
