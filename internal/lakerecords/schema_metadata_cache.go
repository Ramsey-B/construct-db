package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// This is disposable adapter metadata, never schema or snapshot authority. Only
// immutable objects selected by the current protected cut can be looked up. The
// manifest list is still read in full to prove current membership. A missing,
// evicted or damaged entry is rebuilt from the bucket under that same cut.
const schemaMetadataCacheBytes = 64 << 10

// Charge actual payload bytes, not the maximum possible page size. The row
// guard separately bounds index/tuple overhead for many very small pages.
const schemaMetadataCacheTotalBytes = 8 << 20
const schemaMetadataCacheEntries = 4096

// MetadataCacheEvent reports work, never keys, paths or record values. Observers
// run synchronously and must be lightweight and safe for concurrent workers.
type MetadataCacheEvent struct {
	Hit, Miss, Written  bool
	Evicted             int64
	Lookup, Load, Write time.Duration
}

type metadataCacheObserverKey struct{}

func WithMetadataCacheObserver(ctx context.Context, observe func(MetadataCacheEvent)) context.Context {
	return context.WithValue(ctx, metadataCacheObserverKey{}, observe)
}

const schemaMetadataCacheDDL = `CREATE TABLE IF NOT EXISTS lake_admission.schema_metadata_cache (
 namespace TEXT NOT NULL, scope TEXT NOT NULL, cache_key TEXT NOT NULL,
 sequence BIGSERIAL NOT NULL, payload BYTEA NOT NULL, checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,scope,cache_key),
 FOREIGN KEY(namespace,scope) REFERENCES lake_admission.collections(namespace,scope),
 CHECK(length(cache_key)=64), CHECK(length(checksum)=64),
 CHECK(octet_length(payload)<=65536)
);
CREATE INDEX IF NOT EXISTS schema_metadata_cache_age ON lake_admission.schema_metadata_cache(namespace,scope,sequence DESC);
`

func (s *schemaSnapshot) metadataCacheKey(snap TableSnapshot, kind, path string, context any) string {
	b, _ := json.Marshal([]any{"schema-native-metadata-v1", s.collection, snap.TableUUID, kind, path, context})
	return hashString(string(b))
}

func metadataCacheValid(key string, payload []byte, checksum string) bool {
	return len(payload) > 0 && len(payload) <= schemaMetadataCacheBytes && checksum == hashString(key+":"+string(payload))
}

func (s *schemaSnapshot) cachedMetadata(ctx context.Context, key string, load func() ([]byte, error)) ([]byte, error) {
	var event MetadataCacheEvent
	if observe, ok := ctx.Value(metadataCacheObserverKey{}).(func(MetadataCacheEvent)); ok && observe != nil {
		defer func() { observe(event) }()
	}
	start := time.Now()
	a := s.reader.admission
	scope := scopeKey(s.collection)
	var payload []byte
	var checksum string
	err := a.control.QueryRowContext(ctx, `SELECT payload,checksum FROM lake_admission.schema_metadata_cache WHERE namespace=$1 AND scope=$2 AND cache_key=$3`, a.namespace, scope, key).Scan(&payload, &checksum)
	event.Lookup = time.Since(start)
	if err == nil && metadataCacheValid(key, payload, checksum) {
		event.Hit = true
		return payload, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	event.Miss = true
	start = time.Now()
	payload, err = load()
	event.Load = time.Since(start)
	if err != nil || len(payload) == 0 || len(payload) > schemaMetadataCacheBytes {
		// Large pages remain supported by the bounded reader; this
		// limit is cache admission, not a collection or inference limit.
		return payload, err
	}
	start = time.Now()
	defer func() { event.Write = time.Since(start) }()
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Serialize only small control writes/eviction per collection, never bucket
	// I/O. Concurrent or stale readers may evict useful entries, not change truth.
	var locked string
	if err = tx.QueryRowContext(ctx, `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&locked); err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.schema_metadata_cache(namespace,scope,cache_key,payload,checksum) VALUES($1,$2,$3,$4,$5)
ON CONFLICT(namespace,scope,cache_key) DO UPDATE SET payload=EXCLUDED.payload,checksum=EXCLUDED.checksum`, a.namespace, scope, key, payload, hashString(key+":"+string(payload)))
	if err != nil {
		return nil, err
	}
	// Materialize the ranked eviction set once: with sparse per-scope planner
	// statistics a semi-join can otherwise rescan the window for every row.
	eviction, err := tx.ExecContext(ctx, `WITH evict AS MATERIALIZED (SELECT cache_key FROM (
 SELECT cache_key, row_number() OVER newest AS position,
 sum(octet_length(payload)) OVER newest AS payload_bytes
 FROM lake_admission.schema_metadata_cache WHERE namespace=$1 AND scope=$2
 WINDOW newest AS (ORDER BY sequence DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
) ranked WHERE position>$3 OR payload_bytes>$4)
DELETE FROM lake_admission.schema_metadata_cache WHERE namespace=$1 AND scope=$2 AND cache_key IN (SELECT cache_key FROM evict)`, a.namespace, scope, schemaMetadataCacheEntries, schemaMetadataCacheTotalBytes)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	event.Written = true
	event.Evicted, _ = eviction.RowsAffected()
	return payload, nil
}

type schemaManifestEntry struct {
	Status, Content int
	Sequence        sql.NullInt64
	Path, Format    string
	Records, Bytes  int64
	Partition       string
}

func (s *schemaSnapshot) manifestEntriesPage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[schemaManifestEntry], error) {
	// Cache the undecorated entry: sequence inheritance and partition semantics
	// are revalidated using THIS manifest-list descriptor, not a prior snapshot.
	key := s.metadataCacheKey(snap, "manifest-page-v2", path, after)
	b, err := s.cachedMetadata(ctx, key, func() ([]byte, error) {
		page, err := readSchemaManifestPage(ctx, db, snap, path, after)
		if err != nil {
			return nil, err
		}
		return json.Marshal(page)
	})
	if err != nil {
		return schemaMetadataPage[schemaManifestEntry]{}, err
	}
	var page schemaMetadataPage[schemaManifestEntry]
	if json.Unmarshal(b, &page) != nil || page.validate(snap, after, func(v schemaManifestEntry) string { return v.Path }) != nil {
		return schemaMetadataPage[schemaManifestEntry]{}, ErrEvidence
	}
	return page, nil
}

type schemaDeleteTarget struct {
	Path                     string
	Low, High, Rows, Nonnull int64
}

func (s *schemaSnapshot) deleteTargetsPage(ctx context.Context, db *sql.DB, snap TableSnapshot, path, after string) (schemaMetadataPage[schemaDeleteTarget], error) {
	key := s.metadataCacheKey(snap, "position-delete-target-page-v1", path, after)
	b, err := s.cachedMetadata(ctx, key, func() ([]byte, error) {
		page, err := readSchemaDeletePage(ctx, db, snap, path, after)
		if err != nil {
			return nil, err
		}
		return json.Marshal(page)
	})
	if err != nil {
		return schemaMetadataPage[schemaDeleteTarget]{}, err
	}
	var page schemaMetadataPage[schemaDeleteTarget]
	if json.Unmarshal(b, &page) != nil || page.validate(snap, after, func(v schemaDeleteTarget) string { return v.Path }) != nil {
		return schemaMetadataPage[schemaDeleteTarget]{}, ErrEvidence
	}
	return page, nil
}
