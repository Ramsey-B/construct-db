package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"hash"
	"strconv"
	"strings"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Operations retain the cut's use/protection lifecycle, but no engine or lease
// is retained across checkpointed worker turns.
func (s *schemaSnapshot) readPartitionData(ctx context.Context, read func(context.Context, *sql.DB, TableSnapshot) error) (resultErr error) {
	r := s.reader
	if err := r.lifetime.enter(); err != nil {
		return err
	}
	defer r.lifetime.active.Done()
	if !time.Now().Before(s.cut.until) {
		return ErrQueryCut
	}
	ctx, cancel := context.WithDeadline(ctx, s.cut.until)
	defer cancel()
	use, err := r.beginCutExecution(ctx, s.cut)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, r.finishCutExecution(s.cut, use)) }()
	db, release, err := r.queryDB(ctx, s.collection.TenantID)
	if err != nil {
		return err
	}
	defer func() { release(resultErr == nil) }()
	return read(ctx, db, s.cut.tables[s.collection.CollectionID])
}

// Inventory is the compatibility path for repositories without durable inventory
// checkpoints. It reads only record IDs/revisions/content digests, never raw JSON.
// The checkpointed worker uses InventoryPage below. Neither path establishes
// physical partition pruning from logical hash routing.
func (s *schemaSnapshot) Inventory(ctx context.Context, limit int64) (parts []schemacatalog.Partition, complete bool, resultErr error) {
	if limit < 1 || limit > 10000000 {
		return nil, false, ErrQueryBudget
	}
	digests := make([]hash.Hash, 16)
	for i := 0; i < 16; i++ {
		digests[i] = sha256.New()
		parts = append(parts, schemacatalog.Partition{Prefix: string("0123456789abcdef"[i])})
	}
	complete = true
	resultErr = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snapshot TableSnapshot) error {
		if snapshot.SnapshotID == 0 {
			return nil
		}
		rows, err := db.QueryContext(ctx, `SELECT record_id,revision,content_hash FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND NOT deleted ORDER BY record_id LIMIT ?`, snapshot.MetadataLocation, snapshot.SnapshotID, s.collection.TenantID, s.collection.CollectionID, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		var n int64
		previous := ""
		for rows.Next() {
			if n == limit {
				complete = false
				break
			}
			var id, digest string
			var revision int64
			if err = rows.Scan(&id, &revision, &digest); err != nil {
				return err
			}
			if _, err = (jsonprofile.RecordKey{Collection: s.collection, RecordID: id}).Encoding(); err != nil {
				return err
			}
			if id <= previous || revision < 1 || len(digest) != 64 {
				return ErrEvidence
			}
			if _, err = hex.DecodeString(digest); err != nil {
				return ErrEvidence
			}
			previous = id
			n++
			h := sha256.Sum256([]byte(id))
			i := int(h[0] >> 4)
			parts[i].Records++
			schemacatalog.WriteRecordToken(digests[i], id, strconv.FormatInt(revision, 10)+":"+digest)
		}
		return rows.Err()
	})
	if resultErr != nil {
		return nil, false, resultErr
	}
	for i := range parts {
		parts[i].Version = hex.EncodeToString(digests[i].Sum(nil))
	}
	return parts, complete, nil
}

func (s *schemaSnapshot) Page(ctx context.Context, part schemacatalog.Partition, after string, limit int) (page schemacatalog.RecordPage, resultErr error) {
	if len(part.Prefix) != 1 || !strings.Contains("0123456789abcdef", part.Prefix) || limit < 1 || limit > schemacatalog.InferencePageRecords || len(after) > 4096 {
		return page, ErrQueryBudget
	}
	page.Done = true
	if part.Records == 0 {
		return page, nil
	}
	resultErr = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snapshot TableSnapshot) error {
		if snapshot.SnapshotID == 0 {
			return ErrEvidence
		}
		rows, err := db.QueryContext(ctx, `SELECT record_id,revision,content_hash,raw_bytes FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND NOT deleted AND starts_with(sha256(record_id),?) AND record_id>? ORDER BY record_id LIMIT ?`, snapshot.MetadataLocation, snapshot.SnapshotID, s.collection.TenantID, s.collection.CollectionID, part.Prefix, after, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		bytes := 0
		for rows.Next() {
			if len(page.Records) == limit {
				page.Done = false
				break
			}
			var record schemacatalog.InferenceRecord
			var revision int64
			var digest string
			if err = rows.Scan(&record.ID, &revision, &digest, &record.Raw); err != nil {
				return err
			}
			if hashString(string(record.Raw)) != digest || revision < 1 {
				return ErrEvidence
			}
			if len(record.Raw) > schemacatalog.InferencePageBytes {
				return ErrQueryBudget
			}
			if len(page.Records) > 0 && bytes+len(record.Raw) > schemacatalog.InferencePageBytes {
				page.Done = false
				break
			}
			bytes += len(record.Raw)
			record.Version = strconv.FormatInt(revision, 10) + ":" + digest
			page.Records = append(page.Records, record)
		}
		return rows.Err()
	})
	if resultErr != nil {
		return schemacatalog.RecordPage{}, resultErr
	}
	return page, nil
}

var _ schemacatalog.PartitionSnapshot = (*schemaSnapshot)(nil)

// Range publication compares the staged profile with an independently proven
// live count. An exact publication receipt can carry that count across a small
// mutation. A missing or inapplicable receipt uses the native Iceberg scan.
func (s *schemaSnapshot) ExactPopulation(ctx context.Context) (count int64, resultErr error) {
	resultErr = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snapshot TableSnapshot) error {
		if snapshot.SnapshotID == 0 {
			count = 0
			return nil
		}
		if s.livePopulation != nil {
			count = *s.livePopulation
			return nil
		}
		a := s.reader.admission
		receipt, err := a.readLivePopulation(ctx, s.collection, snapshot)
		if err != nil {
			return err
		}
		if receipt.Valid {
			defer queryPhase(ctx, "schema_population_receipt", -1)()
			count = receipt.Int64
			return nil
		}
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM iceberg_scan(?,snapshot_from_id:=?)
WHERE tenant_id=? AND collection_id=? AND NOT deleted`, snapshot.MetadataLocation, snapshot.SnapshotID,
			s.collection.TenantID, s.collection.CollectionID).Scan(&count); err != nil {
			return err
		}
		return a.seedLivePopulation(ctx, s.collection, snapshot, count)
	})
	return count, resultErr
}

func (a *Admission) readLivePopulation(ctx context.Context, c jsonprofile.Collection, s TableSnapshot) (sql.NullInt64, error) {
	if a == nil || a.control == nil {
		return sql.NullInt64{}, nil
	}
	return readSnapshotLivePopulation(ctx, a.control, a.namespace, c, s)
}

func readSnapshotLivePopulation(ctx context.Context, q bulkQuerier, namespace string, c jsonprofile.Collection, s TableSnapshot) (sql.NullInt64, error) {
	var count sql.NullInt64
	err := q.QueryRowContext(ctx, `SELECT live_rows FROM lake_admission.record_identity_sources
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5`,
		namespace, scopeKey(c), s.TableUUID, s.SnapshotID, mutationIdentityVersion).Scan(&count)
	if errors.Is(err, sql.ErrNoRows) {
		return count, nil
	}
	return count, err
}

func (a *Admission) seedLivePopulation(ctx context.Context, c jsonprofile.Collection, s TableSnapshot, count int64) error {
	if a == nil || a.control == nil {
		return nil
	}
	// Never create an identity proof here. A native population scan can fill
	// in a missing count only while the publisher's exact-cut proof is present.
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.record_identity_sources SET live_rows=$6
WHERE namespace=$1 AND scope=$2 AND table_uuid=$3 AND snapshot_id=$4 AND version=$5 AND live_rows IS NULL`,
		a.namespace, scopeKey(c), s.TableUUID, s.SnapshotID, mutationIdentityVersion, count)
	return err
}

var _ schemacatalog.ExactPopulationSnapshot = (*schemaSnapshot)(nil)

// InventoryPage uses the same snapshot-aware live-row reader as raw Page: native
// position/equality deletes are not bypassed by reading Parquet files directly.
// This bounds returned metadata, not physical I/O: keyset pages may still scan
// unrelated row groups until native change/unit discovery replaces this adapter.
func (s *schemaSnapshot) InventoryPage(ctx context.Context, after string, limit int) (page schemacatalog.InventoryPage, resultErr error) {
	if limit < 1 || limit > schemacatalog.InventoryPageRecords || len(after) > 4096 {
		return page, ErrQueryBudget
	}
	page.Done = true
	resultErr = s.readPartitionData(ctx, func(ctx context.Context, db *sql.DB, snapshot TableSnapshot) error {
		if snapshot.SnapshotID == 0 {
			return nil
		}
		rows, err := db.QueryContext(ctx, `SELECT record_id,revision,content_hash FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id=? AND NOT deleted AND record_id>? ORDER BY record_id LIMIT ?`, snapshot.MetadataLocation, snapshot.SnapshotID, s.collection.TenantID, s.collection.CollectionID, after, limit+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		previous := after
		bytes := 0
		for rows.Next() {
			var record schemacatalog.InventoryRecord
			var revision int64
			var digest string
			if err = rows.Scan(&record.ID, &revision, &digest); err != nil {
				return err
			}
			if _, err = (jsonprofile.RecordKey{Collection: s.collection, RecordID: record.ID}).Encoding(); err != nil {
				return err
			}
			if record.ID <= previous || revision < 1 || len(digest) != 64 {
				return ErrEvidence
			}
			if _, err = hex.DecodeString(digest); err != nil {
				return ErrEvidence
			}
			if len(page.Records) == limit {
				page.Done = false
				break
			}
			record.Version = strconv.FormatInt(revision, 10) + ":" + digest
			if bytes+len(record.ID)+len(record.Version) > schemacatalog.InventoryPageBytes {
				page.Done = false
				break
			}
			bytes += len(record.ID) + len(record.Version)
			previous = record.ID
			page.Records = append(page.Records, record)
		}
		return rows.Err()
	})
	if resultErr != nil {
		return schemacatalog.InventoryPage{}, resultErr
	}
	return page, nil
}

var _ schemacatalog.InventorySnapshot = (*schemaSnapshot)(nil)
