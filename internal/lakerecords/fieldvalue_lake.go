package lakerecords

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// FieldValueLake is the DuckDB writer for the selected FV1 shared field-hash
// Iceberg layout. Logical callers depend on fieldvalue.Writer; an Aurora-native
// implementation can replace this adapter without changing extraction, work or
// coverage semantics.
type FieldValueLake struct {
	open      OpenDB
	load      LoadTableSnapshot
	register  RegisterBulkFiles
	catalog   string
	namespace string
	baseTable string
	buckets   int
	shards    int
	sessions  *publicationSessions // private to one sequential worker Run loop
}

// WithBulkFileRegistrar enables the volume path: final partition-conforming
// Parquet is uploaded and registered without a DuckDB scan of the shared table.
func (l *FieldValueLake) WithBulkFileRegistrar(load LoadTableSnapshot, register RegisterBulkFiles) (*FieldValueLake, error) {
	if l == nil || load == nil || register == nil || !explicitFieldValueGeneration(l.baseTable) {
		return nil, ErrEvidence
	}
	next := *l
	next.load, next.register = load, register
	return &next, nil
}

// explicitFieldValueGeneration requires append-only bulk tables to name their
// physical generation. The generation is deliberately not fixed to v2: rolling
// replacement advances it while job and coverage fences prevent cross-generation
// replay. Unversioned or zero-padded names fail closed because they make operator
// intent and physical ownership ambiguous.
func explicitFieldValueGeneration(table string) bool {
	marker := strings.LastIndex(table, "_v")
	if marker < 1 || marker+2 >= len(table) || table[marker+2] == '0' {
		return false
	}
	for _, digit := range table[marker+2:] {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

func (l *FieldValueLake) BulkPartitionCounts() (int, int) {
	return l.buckets, min(l.buckets*2, 1024)
}

func NewFieldValueLake(open OpenDB, catalog, namespace, table string, buckets int) (*FieldValueLake, error) {
	return NewShardedFieldValueLake(open, catalog, namespace, table, buckets, 1)
}

// NewShardedFieldValueLake deterministically routes a collection scope to one
// of a bounded number of shared occurrence tables. Each shard retains the FV1
// field-hash bucket layout. Sharding removes the single Iceberg metadata-commit
// point without creating a table per collection or changing logical rows.
func NewShardedFieldValueLake(open OpenDB, catalog, namespace, table string, buckets, shards int) (*FieldValueLake, error) {
	if open == nil || !identifier.MatchString(catalog) || !identifier.MatchString(namespace) || !identifier.MatchString(table) ||
		buckets < 1 || buckets > 1024 || shards < 1 || shards > 1024 || len(table) > 55 {
		return nil, ErrEvidence
	}
	return &FieldValueLake{open: open, catalog: catalog, namespace: namespace, baseTable: table, buckets: buckets, shards: shards}, nil
}

// PostingSnapshotTable is the value-hash-organized membership sidecar paired
// with one occurrence shard. The suffix is deterministic so readers can bind it
// through published coverage without learning writer configuration.
func (l *FieldValueLake) PostingSnapshotTable(scope fieldvalue.Scope) (string, error) {
	table, err := l.SnapshotTable(scope)
	if err != nil {
		return "", err
	}
	posting := table + "_p"
	if !identifier.MatchString(posting) {
		return "", fieldvalue.ErrInvalid
	}
	return posting, nil
}

func (l *FieldValueLake) SnapshotTable(scope fieldvalue.Scope) (string, error) {
	if !scope.Valid() {
		return "", fieldvalue.ErrInvalid
	}
	if l.shards == 1 {
		return l.baseTable, nil
	}
	wire, _ := json.Marshal([]string{scope.Tenant, scope.Namespace, scope.Collection})
	digest := sha256.Sum256(wire)
	return fmt.Sprintf("%s_s%04x", l.baseTable, binary.BigEndian.Uint64(digest[:8])%uint64(l.shards)), nil
}

func (l *FieldValueLake) physicalTable(scope fieldvalue.Scope) (string, error) {
	table, err := l.SnapshotTable(scope)
	if err != nil {
		return "", err
	}
	return l.catalog + "." + l.namespace + "." + table, nil
}

func (l *FieldValueLake) physicalPostingTable(scope fieldvalue.Scope) (string, error) {
	table, err := l.PostingSnapshotTable(scope)
	if err != nil {
		return "", err
	}
	return l.catalog + "." + l.namespace + "." + table, nil
}

// Ensure is deployment provisioning, never a per-write schema mutation. Array
// ancestry is JSON-encoded into scalar columns so the common layout remains
// readable by engines that do not expose Iceberg list columns.
func (l *FieldValueLake) Ensure(ctx context.Context) error {
	db, release, err := l.mutationDB(ctx)
	if err != nil {
		return err
	}
	defer release()
	if _, err = db.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+l.catalog+"."+l.namespace); err != nil {
		return err
	}
	for shard := 0; shard < l.shards; shard++ {
		table := l.baseTable
		if l.shards > 1 {
			table = fmt.Sprintf("%s_s%04x", l.baseTable, shard)
		}
		_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s.%s (
 tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,
 record_id VARCHAR,record_revision BIGINT,content_proof VARCHAR,table_uuid VARCHAR,
	 source_snapshot VARCHAR,value_type VARCHAR,value_digest VARCHAR,digest_key_id VARCHAR,
	 canonical_value VARCHAR,array_field_lineage VARCHAR,array_ordinal_lineage VARCHAR,lineage_depth INTEGER,
	 occurrence_count BIGINT,extraction_version VARCHAR,normalization_version VARCHAR,known_noise BOOLEAN)
 PARTITIONED BY (bucket(%d,field_id)) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`, l.catalog, l.namespace, table, l.buckets))
		if err != nil {
			return err
		}
		if _, err = db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE %s.%s.%s ADD COLUMN IF NOT EXISTS known_noise BOOLEAN DEFAULT false`, l.catalog, l.namespace, table)); err != nil {
			return err
		}
		postingBuckets := min(l.buckets*2, 1024)
		_, err = db.ExecContext(ctx, fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s.%s.%s_p (
 tenant VARCHAR,namespace VARCHAR,collection VARCHAR,field_id VARCHAR,
 record_id VARCHAR,record_revision BIGINT,value_type VARCHAR,value_digest VARCHAR,
 digest_key_id VARCHAR,occurrence_count BIGINT,extraction_version VARCHAR,normalization_version VARCHAR)
 PARTITIONED BY (bucket(%d,value_digest)) WITH ('format-version'='2',
 'write.parquet.compression-codec'='zstd','write.metadata.delete-after-commit.enabled'='false')`,
			l.catalog, l.namespace, table, postingBuckets))
		if err != nil {
			return err
		}
	}
	return nil
}

type fieldValuePostingRow struct {
	fieldvalue.Scope
	FieldID, RecordID, Type, ValueDigest, DigestKeyID string
	RecordRevision, Occurrences                       int64
}

type fieldValuePostingKey struct {
	fieldID, recordID, kind, digest, digestKeyID string
}

func fieldValuePostingRows(batch fieldvalue.WriteBatch) []fieldValuePostingRow {
	rows := make([]fieldValuePostingRow, 0)
	for _, record := range batch.Records {
		byValue := map[fieldValuePostingKey]int64{}
		for _, occurrence := range record.Occurrences {
			// Automatic posting nomination deliberately excludes booleans, nulls,
			// decimals, wide integers and the fixed placeholder vocabulary. Those
			// fields remain queryable and measurable when explicitly selected.
			if occurrence.KnownNoise || occurrence.Type != fieldvalue.TypeString && occurrence.Type != fieldvalue.TypeInteger {
				continue
			}
			key := fieldValuePostingKey{occurrence.FieldID, occurrence.RecordID, occurrence.Type, occurrence.ValueDigest, occurrence.DigestKeyID}
			byValue[key] += occurrence.Count
		}
		for key, count := range byValue {
			rows = append(rows, fieldValuePostingRow{Scope: batch.Scope, FieldID: key.fieldID, RecordID: record.RecordID,
				Type: key.kind, ValueDigest: key.digest, DigestKeyID: key.digestKeyID,
				RecordRevision: record.Revision, Occurrences: count})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.ValueDigest != b.ValueDigest {
			return a.ValueDigest < b.ValueDigest
		}
		if a.FieldID != b.FieldID {
			return a.FieldID < b.FieldID
		}
		if a.RecordID != b.RecordID {
			return a.RecordID < b.RecordID
		}
		return a.Type < b.Type
	})
	return rows
}

func encodeLineage(occurrence fieldvalue.Occurrence) (string, string, error) {
	fields := make([]string, len(occurrence.MemberLineage))
	ordinals := make([]uint32, len(occurrence.MemberLineage))
	for i, member := range occurrence.MemberLineage {
		fields[i], ordinals[i] = member.ArrayFieldID, member.Ordinal
	}
	fieldWire, err := json.Marshal(fields)
	if err != nil {
		return "", "", err
	}
	ordinalWire, err := json.Marshal(ordinals)
	if err != nil {
		return "", "", err
	}
	return string(fieldWire), string(ordinalWire), nil
}

func (l *FieldValueLake) Apply(ctx context.Context, batch fieldvalue.WriteBatch) error {
	return l.apply(ctx, batch, false)
}

// ApplyRebuildStart atomically removes every old occurrence in the scope and
// writes the first backfill page. Later pages use Apply. A crash before commit
// changes neither side; a crash after commit safely replays this same operation.
func (l *FieldValueLake) ApplyRebuildStart(ctx context.Context, batch fieldvalue.WriteBatch) error {
	return l.apply(ctx, batch, true)
}

func (l *FieldValueLake) apply(ctx context.Context, batch fieldvalue.WriteBatch, resetScope bool) (resultErr error) {
	if !batch.Valid() {
		return fieldvalue.ErrInvalid
	}
	phase, started := "field_mutation_stage", time.Now()
	nextPhase := func(next string) {
		observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: phase, Success: true, Elapsed: time.Since(started)})
		phase, started = next, time.Now()
	}
	defer func() {
		observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: phase, Success: resultErr == nil, Elapsed: time.Since(started)})
	}()
	// Encode the bounded mutation page once. Thousands of scalar VALUES
	// parameters force repeated parsing and can create many tiny Iceberg files
	// within one transaction. A columnar input uses one INSERT per table without
	// changing the delete/replay or cross-table transaction boundary.
	dir, err := os.MkdirTemp("", "constructdb-field-mutation-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	occurrences, postings, err := stageFieldValueMutation(ctx, dir, batch)
	if err != nil {
		return err
	}
	nextPhase("field_mutation_open")
	db, release, err := l.mutationDB(ctx)
	if err != nil {
		return err
	}
	defer release()
	table, err := l.physicalTable(batch.Scope)
	if err != nil {
		return err
	}
	postingTable, err := l.physicalPostingTable(batch.Scope)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	deleteArgs := []any{batch.Scope.Tenant, batch.Scope.Namespace, batch.Scope.Collection}
	deleteSQL := `DELETE FROM ` + table + ` WHERE tenant=? AND namespace=? AND collection=?`
	if !resetScope {
		ids := make([]any, len(batch.Records))
		for i, record := range batch.Records {
			ids[i] = record.RecordID
		}
		deleteSQL += ` AND record_id IN (` + strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",") + `)`
		deleteArgs = append(deleteArgs, ids...)
	}
	nextPhase("field_mutation_delete_occurrences")
	if _, err = tx.ExecContext(ctx, deleteSQL, deleteArgs...); err != nil {
		return err
	}
	postingDeleteSQL := `DELETE FROM ` + postingTable + ` WHERE tenant=? AND namespace=? AND collection=?`
	if !resetScope {
		postingDeleteSQL += ` AND record_id IN (` + strings.TrimSuffix(strings.Repeat("?,", len(batch.Records)), ",") + `)`
	}
	nextPhase("field_mutation_delete_postings")
	if _, err = tx.ExecContext(ctx, postingDeleteSQL, deleteArgs...); err != nil {
		return err
	}

	for _, input := range []struct{ table, columns, path string }{
		{table, fieldValueOccurrenceColumns, occurrences},
		{postingTable, fieldValuePostingColumns, postings},
	} {
		if input.path == "" {
			continue
		}
		if input.table == table {
			nextPhase("field_mutation_insert_occurrences")
		} else {
			nextPhase("field_mutation_insert_postings")
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO "+input.table+" ("+input.columns+") SELECT "+input.columns+" FROM read_parquet(?)", input.path); err != nil {
			return err
		}
	}
	nextPhase("field_mutation_commit")
	if err = tx.Commit(); err != nil {
		return err
	}
	return nil
}

func (l *FieldValueLake) ResetScope(ctx context.Context, scope fieldvalue.Scope) error {
	return l.resetFieldValues(ctx, scope, nil)
}

func (l *FieldValueLake) resetFields(ctx context.Context, scope fieldvalue.Scope, fields []string) error {
	if len(fields) == 0 {
		return ErrEvidence
	}
	return l.resetFieldValues(ctx, scope, fields)
}

func (l *FieldValueLake) resetFieldValues(ctx context.Context, scope fieldvalue.Scope, fields []string) error {
	if !scope.Valid() {
		return fieldvalue.ErrInvalid
	}
	db, release, err := l.mutationDB(ctx)
	if err != nil {
		return err
	}
	defer release()
	table, err := l.physicalTable(scope)
	if err != nil {
		return err
	}
	postingTable, err := l.physicalPostingTable(scope)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	predicate := " WHERE tenant=? AND namespace=? AND collection=?"
	args := []any{scope.Tenant, scope.Namespace, scope.Collection}
	if len(fields) > 0 {
		predicate += " AND field_id IN (" + strings.TrimSuffix(strings.Repeat("?,", len(fields)), ",") + ")"
		for _, id := range fields {
			args = append(args, id)
		}
	}
	for _, physical := range []string{table, postingTable} {
		if _, err = tx.ExecContext(ctx, "DELETE FROM "+physical+predicate, args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

var _ fieldvalue.Writer = (*FieldValueLake)(nil)
var _ fieldvalue.RebuildWriter = (*FieldValueLake)(nil)
