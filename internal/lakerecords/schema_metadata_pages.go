package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const schemaMetadataPageEntries = 128
const schemaMetadataPageBytes = 256 << 10

type schemaMetadataPage[T any] struct {
	Entries []T
	Next    string
	Done    bool
}

func (p schemaMetadataPage[T]) validate(snap TableSnapshot, after string, path func(T) string) error {
	if len(p.Entries) > schemaMetadataPageEntries || len(p.Entries) == 0 && (!p.Done || p.Next != after) {
		return ErrEvidence
	}
	last, size := after, 0
	for _, v := range p.Entries {
		key := path(v)
		if key <= last || !retentionPayloadPath(snap.MetadataLocation, key) {
			return ErrEvidence
		}
		wire, err := json.Marshal(v)
		if err != nil {
			return err
		}
		size += len(wire)
		if size > schemaMetadataPageBytes {
			return ErrEvidence
		}
		last = key
	}
	if p.Next != last {
		return ErrEvidence
	}
	return nil
}

// Bound Go materialization and preserve an explicit exhaustion proof. Keyset
// selection still scans inside the immutable object; this is not Avro block IO.
func readSchemaMetadataPage[T any](rows *sql.Rows, snap TableSnapshot, after string, scan func(*sql.Rows) (T, string, error)) (schemaMetadataPage[T], error) {
	return readSchemaMetadataPageLimit(rows, snap, after, schemaMetadataPageEntries, scan)
}

func readSchemaMetadataPageLimit[T any](rows *sql.Rows, snap TableSnapshot, after string, limit int, scan func(*sql.Rows) (T, string, error)) (schemaMetadataPage[T], error) {
	return readMetadataPageLimit(rows, after, limit, func(path string) bool { return retentionPayloadPath(snap.MetadataLocation, path) }, scan)
}

func readMetadataPageLimit[T any](rows *sql.Rows, after string, limit int, validPath func(string) bool, scan func(*sql.Rows) (T, string, error)) (schemaMetadataPage[T], error) {
	defer rows.Close()
	p := schemaMetadataPage[T]{Next: after, Done: true}
	bytes := 0
	for rows.Next() {
		v, key, err := scan(rows)
		if err != nil {
			return schemaMetadataPage[T]{}, err
		}
		// Check the lookahead too, so a duplicate at a page boundary cannot be
		// skipped by the next query's strict-greater-than predicate.
		if key <= p.Next || !validPath(key) {
			return schemaMetadataPage[T]{}, ErrEvidence
		}
		wire, err := json.Marshal(v)
		if err != nil {
			return schemaMetadataPage[T]{}, err
		}
		if len(p.Entries) == limit || bytes+len(wire) > schemaMetadataPageBytes {
			if len(p.Entries) == 0 {
				return schemaMetadataPage[T]{}, ErrQueryBudget
			}
			p.Done = false
			break
		}
		p.Entries = append(p.Entries, v)
		bytes += len(wire)
		p.Next = key
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return schemaMetadataPage[T]{}, err
	}
	return p, nil
}

const manifestListPageSQL = `SELECT CASE WHEN octet_length(encode(manifest_path))<=4096 THEN manifest_path END,manifest_length,sequence_number,partition_spec_id`

func readManifestListPage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[inventoryManifest], error) {
	if !retentionAvroPath(snap.MetadataLocation, path) || after != "" && !retentionAvroPath(snap.MetadataLocation, after) {
		return schemaMetadataPage[inventoryManifest]{}, ErrEvidence
	}
	rows, err := db.QueryContext(ctx, manifestListPageSQL+` FROM read_avro(?) WHERE manifest_path IS NULL OR manifest_path>? ORDER BY manifest_path NULLS FIRST LIMIT ?`, path, after, schemaMetadataPageEntries+1)
	if err != nil {
		return schemaMetadataPage[inventoryManifest]{}, err
	}
	return readMetadataPageLimit(rows, after, schemaMetadataPageEntries, func(p string) bool { return retentionAvroPath(snap.MetadataLocation, p) }, func(rows *sql.Rows) (inventoryManifest, string, error) {
		var v inventoryManifest
		err := rows.Scan(&v.Path, &v.Bytes, &v.Sequence, &v.Spec)
		return v, v.Path, err
	})
}

func readSchemaManifestPage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[schemaManifestEntry], error) {
	if !retentionAvroPath(snap.MetadataLocation, path) || after != "" && !retentionPayloadPath(snap.MetadataLocation, after) {
		return schemaMetadataPage[schemaManifestEntry]{}, ErrEvidence
	}
	rows, err := db.QueryContext(ctx, `SELECT status,sequence_number,data_file.content,
 CASE WHEN octet_length(encode(data_file.file_path))<=4096 THEN data_file.file_path END,
 CASE WHEN length(data_file.file_format)<=32 THEN data_file.file_format END,data_file.record_count,data_file.file_size_in_bytes,
 CASE WHEN octet_length(encode(coalesce(to_json(data_file.partition)::VARCHAR,'{}')))<=4096 THEN coalesce(to_json(data_file.partition)::VARCHAR,'{}') END
 FROM read_avro(?) WHERE data_file.file_path IS NULL OR data_file.file_path>? ORDER BY data_file.file_path NULLS FIRST LIMIT ?`, path, after, schemaMetadataPageEntries+1)
	if err != nil {
		return schemaMetadataPage[schemaManifestEntry]{}, err
	}
	return readSchemaMetadataPage(rows, snap, after, func(rows *sql.Rows) (schemaManifestEntry, string, error) {
		var v schemaManifestEntry
		err := rows.Scan(&v.Status, &v.Sequence, &v.Content, &v.Path, &v.Format, &v.Records, &v.Bytes, &v.Partition)
		return v, v.Path, err
	})
}

func readSchemaDeletePage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[schemaDeleteTarget], error) {
	if !retentionPayloadPath(snap.MetadataLocation, path) || after != "" && !retentionPayloadPath(snap.MetadataLocation, after) {
		return schemaMetadataPage[schemaDeleteTarget]{}, ErrEvidence
	}
	rows, err := db.QueryContext(ctx, `SELECT CASE WHEN octet_length(encode(file_path))<=4096 THEN file_path END,min(pos),max(pos),count(*),count(pos) FROM read_parquet(?) WHERE file_path IS NULL OR file_path>? GROUP BY file_path ORDER BY file_path NULLS FIRST LIMIT ?`, path, after, schemaMetadataPageEntries+1)
	if err != nil {
		return schemaMetadataPage[schemaDeleteTarget]{}, err
	}
	return readSchemaMetadataPage(rows, snap, after, func(rows *sql.Rows) (schemaDeleteTarget, string, error) {
		var v schemaDeleteTarget
		err := rows.Scan(&v.Path, &v.Low, &v.High, &v.Rows, &v.Nonnull)
		return v, v.Path, err
	})
}
