package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"jsonstorage/internal/jsonprofile"
)

type bulkHeadSeed struct {
	RecordHash string `json:"record_hash"`
	RecordID   string `json:"record_id"`
	Revision   int64  `json:"revision"`
}

type bulkSegmentState struct {
	Path   string `json:"path"`
	Digest string `json:"digest"`
	Rows   int64  `json:"rows"`
}

// PublishBulkPlan owns the collection-level fence around Store publication.
// PostgreSQL stores one job row per collection, not one row per imported record.
// A publishing row survives process death; retrying the same identity makes the
// Store reconcile the exact image before this row advances to published.
func (a *Admission) PublishBulkPlan(ctx context.Context, importID, dir string) (BulkPublishResult, error) {
	if importID == "" || len(importID) > 4096 || !utf8.ValidString(importID) || strings.IndexByte(importID, 0) >= 0 {
		return BulkPublishResult{}, errors.New("invalid bulk import ID")
	}
	plan, digest, verified, err := LoadBulkPlan(ctx, dir)
	if err != nil {
		return BulkPublishResult{}, err
	}
	result := BulkPublishResult{ManifestDigest: digest, Rows: verified.Rows, RawBytes: verified.RawBytes, Segments: verified.Segments}
	scope := scopeKey(plan.Collection)
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, a.namespace, scope, plan.Collection.TenantID, plan.Collection.CollectionID)
	if err != nil {
		return result, err
	}
	var tenant, collection string
	var pending, receipts int64
	if err = tx.QueryRowContext(ctx, `SELECT tenant,collection,pending,receipts FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&tenant, &collection, &pending, &receipts); err != nil {
		return result, err
	}
	if tenant != plan.Collection.TenantID || collection != plan.Collection.CollectionID {
		return result, ErrEvidence
	}
	var existingID, existingDigest, state string
	var snapshot int64
	resumed := false
	err = tx.QueryRowContext(ctx, `SELECT import_id,manifest_digest,state,snapshot_id FROM lake_admission.bulk_imports WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&existingID, &existingDigest, &state, &snapshot)
	if err == nil {
		if existingID != importID || existingDigest != digest {
			return result, ErrConflict
		}
		if state == "published" {
			result.Reconciled = true
			result.ReconciledSegments = verified.Segments
			result.SnapshotID = snapshot
			return result, tx.Commit()
		}
		resumed = true
	} else if !errors.Is(err, sql.ErrNoRows) {
		return result, err
	} else {
		var heads int64
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.heads WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&heads); err != nil {
			return result, err
		}
		if pending != 0 || receipts != 0 || heads != 0 {
			return result, ErrConflict
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.bulk_imports(namespace,scope,tenant,collection,import_id,manifest_digest,state,rows,raw_bytes,segments)
 VALUES($1,$2,$3,$4,$5,$6,'publishing',$7,$8,$9)`, a.namespace, scope, plan.Collection.TenantID, plan.Collection.CollectionID, importID, digest, verified.Rows, verified.RawBytes, verified.Segments)
		if err != nil {
			return result, err
		}
	}
	segmentStates := make([]bulkSegmentState, len(plan.Segments))
	for i, segment := range plan.Segments {
		segmentStates[i] = bulkSegmentState{Path: segment.Path, Digest: segment.SHA256, Rows: segment.Rows}
	}
	segmentWire, _ := json.Marshal(segmentStates)
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.bulk_import_segments(namespace,scope,path,digest,rows,state)
 SELECT $1,$2,i.path,i.digest,i.rows,'publishing' FROM jsonb_to_recordset($3::jsonb) AS i(path TEXT,digest TEXT,rows BIGINT)
 ON CONFLICT DO NOTHING`, a.namespace, scope, string(segmentWire))
	if err != nil {
		return result, err
	}
	var segmentCount int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.bulk_import_segments WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&segmentCount); err != nil || segmentCount != len(plan.Segments) {
		return result, ErrEvidence
	}
	for _, segment := range plan.Segments {
		var storedDigest string
		var storedRows int64
		if err = tx.QueryRowContext(ctx, `SELECT digest,rows FROM lake_admission.bulk_import_segments WHERE namespace=$1 AND scope=$2 AND path=$3`, a.namespace, scope, segment.Path).Scan(&storedDigest, &storedRows); err != nil || storedDigest != segment.SHA256 || storedRows != segment.Rows {
			return result, ErrEvidence
		}
	}
	if err = tx.Commit(); err != nil {
		return result, err
	}

	if err = a.store.EnsureCollection(ctx, plan.Collection); err != nil {
		return result, err
	}
	// The layout must exist before the data commit. A protected Iceberg cut
	// uses its own schema ID and cannot borrow columns from a later DDL commit.
	if err = a.store.enrollBulkProjections(ctx, dir, plan); err != nil {
		return result, err
	}
	result.Reconciled = resumed
	var expectedBefore int64
	for i := 0; i < len(plan.Segments); {
		segment := plan.Segments[i]
		var segmentState, storedDigest string
		var storedRows, segmentSnapshot int64
		if err = a.control.QueryRowContext(ctx, `SELECT state,digest,rows,snapshot_id FROM lake_admission.bulk_import_segments
 WHERE namespace=$1 AND scope=$2 AND path=$3`, a.namespace, scope, segment.Path).Scan(&segmentState, &storedDigest, &storedRows, &segmentSnapshot); err != nil {
			return result, err
		}
		if storedDigest != segment.SHA256 || storedRows != segment.Rows {
			return result, ErrEvidence
		}
		if segmentState == "published" {
			result.SnapshotID = segmentSnapshot
			result.ReconciledSegments++
			expectedBefore += segment.Rows
			i++
			continue
		}
		if segmentState != "publishing" {
			return result, ErrEvidence
		}

		// Group only consecutive unpublished segments. The grouping is derived
		// from immutable manifest sizes, so retry chooses the same boundary after
		// a post-commit/pre-checkpoint death. Older individually checkpointed
		// imports can still resume at their first unfinished segment.
		candidates := a.store.bulkCommitGroup(plan.Segments[i:])
		group := make([]BulkSegment, 0, len(candidates))
		for _, candidate := range candidates {
			var state, digest string
			var rows int64
			if err = a.control.QueryRowContext(ctx, `SELECT state,digest,rows FROM lake_admission.bulk_import_segments
 WHERE namespace=$1 AND scope=$2 AND path=$3`, a.namespace, scope, candidate.Path).Scan(&state, &digest, &rows); err != nil {
				return result, err
			}
			if digest != candidate.SHA256 || rows != candidate.Rows {
				return result, ErrEvidence
			}
			if state == "published" {
				break
			}
			if state != "publishing" {
				return result, ErrEvidence
			}
			group = append(group, candidate)
		}
		if len(group) == 0 {
			return result, ErrEvidence
		}
		published, publishErr := a.store.publishBulkSegments(ctx, dir, plan.Collection, group, expectedBefore)
		if publishErr != nil {
			return result, publishErr
		}
		result.Reconciled = result.Reconciled || published.Reconciled
		result.VerifiedDataFiles += published.DataFiles
		if published.Reconciled {
			result.ReconciledSegments += len(group)
		} else {
			result.PublishedCommits++
		}
		result.SnapshotID = published.SnapshotID
		checkpoint, beginErr := a.control.BeginTx(ctx, nil)
		if beginErr != nil {
			return result, beginErr
		}
		checkpointOK := true
		if err = a.checkpointBulkIdentity(ctx, checkpoint, scope, importID, digest, expectedBefore, bulkSegmentsRows(group), published.verified); err != nil {
			_ = checkpoint.Rollback()
			return result, err
		}
		for _, committed := range group {
			changed, updateErr := checkpoint.ExecContext(ctx, `UPDATE lake_admission.bulk_import_segments SET state='published',snapshot_id=$4,native_path=$7,updated_at=clock_timestamp()
 WHERE namespace=$1 AND scope=$2 AND path=$3 AND digest=$5 AND rows=$6 AND state='publishing'`, a.namespace, scope, committed.Path, published.SnapshotID, committed.SHA256, committed.Rows, published.headFiles[committed.SHA256])
			if updateErr != nil {
				_ = checkpoint.Rollback()
				return result, updateErr
			}
			if n, rowsErr := changed.RowsAffected(); rowsErr != nil || n != 1 {
				checkpointOK = false
				break
			}
		}
		if !checkpointOK {
			_ = checkpoint.Rollback()
			return result, ErrEvidence
		}
		if err = checkpoint.Commit(); err != nil {
			return result, err
		}
		expectedBefore += bulkSegmentsRows(group)
		i += len(group)
	}
	if expectedBefore != plan.LiveRows {
		return result, ErrEvidence
	}
	tx, err = a.control.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	var lockedState string
	if err = tx.QueryRowContext(ctx, `SELECT state FROM lake_admission.bulk_imports WHERE namespace=$1 AND scope=$2 AND import_id=$3 AND manifest_digest=$4 FOR UPDATE`, a.namespace, scope, importID, digest).Scan(&lockedState); err != nil {
		return result, err
	}
	if lockedState != "publishing" && lockedState != "published" {
		return result, ErrEvidence
	}
	if lockedState == "published" {
		// Another publisher completed while this attempt verified. Never regress
		// a newer live-write proof or notify derived workers again.
		result.Reconciled = true
		return result, tx.Commit()
	}
	changed, err := tx.ExecContext(ctx, `UPDATE lake_admission.bulk_imports b SET state='published',snapshot_id=$5,updated_at=clock_timestamp(),
 head_partitions=CASE WHEN identity_version=$7 AND identity_uuid<>'' AND identity_snapshot=$5 AND identity_rows=rows
 AND segments=(SELECT count(*) FROM lake_admission.bulk_import_segments s
 WHERE s.namespace=b.namespace AND s.scope=b.scope AND s.state='published' AND s.native_path<>'')
 THEN $6 ELSE 0 END
 WHERE namespace=$1 AND scope=$2 AND import_id=$3 AND manifest_digest=$4`, a.namespace, scope, importID, digest, result.SnapshotID, plan.Partitions, bulkIdentityVersion)
	if err != nil {
		return result, err
	}
	if n, rowsErr := changed.RowsAffected(); rowsErr != nil || n != 1 {
		return result, ErrEvidence
	}
	// The complete verified prefix and visibility notification become durable
	// together. Old/unqualified checkpoints cannot be silently promoted.
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.record_identity_sources(namespace,scope,table_uuid,snapshot_id,version,live_rows)
 SELECT namespace,scope,identity_uuid,identity_snapshot,$5,$7 FROM lake_admission.bulk_imports
 WHERE namespace=$1 AND scope=$2 AND import_id=$3 AND manifest_digest=$4
 AND identity_version=$6 AND identity_rows=rows AND identity_snapshot=snapshot_id AND identity_snapshot>0
 ON CONFLICT(namespace,scope) DO UPDATE SET table_uuid=excluded.table_uuid,snapshot_id=excluded.snapshot_id,version=excluded.version,live_rows=excluded.live_rows,integer_totals=NULL`, a.namespace, scope, importID, digest, mutationIdentityVersion, bulkIdentityVersion, verified.liveRows)
	if err != nil {
		return result, err
	}
	// The initial image has no per-record receipts, so it cannot rely on the
	// ordinary publication completion path to wake derived metadata. Commit all
	// three collection-level notifications with the visibility fence: callers
	// never observe a published bulk import that can be permanently missed by
	// schema, compact-query or relationship evidence workers.
	if err = a.requestSchemaRefresh(ctx, tx, scope); err != nil {
		return result, err
	}
	if err = a.requestProjectionArtifact(ctx, tx, scope); err != nil {
		return result, err
	}
	if err = a.requestFieldValueBackfill(ctx, tx, scope); err != nil {
		return result, err
	}
	if err = tx.Commit(); err != nil {
		return result, err
	}
	return result, nil
}

// hydrateBulkHeads materializes only the revisions touched by a later live
// write. It performs lake I/O without a PostgreSQL lock, then rechecks the
// published fence under the same collection lock used by ordinary admission.
func (a *Admission) hydrateBulkHeads(ctx context.Context, owned []Mutation) error {
	c := owned[0].Key.Collection
	scope := scopeKey(c)
	var state, uuid string
	var partitions int
	err := a.control.QueryRowContext(ctx, `SELECT state,identity_uuid,head_partitions FROM lake_admission.bulk_imports WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&state, &uuid, &partitions)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if state == "publishing" {
		return ErrBulkImportActive
	}
	entries := make([]bulkHeadSeed, len(owned))
	for i, mutation := range owned {
		entries[i] = bulkHeadSeed{RecordHash: hashString(mutation.Key.RecordID), RecordID: mutation.Key.RecordID}
	}
	wire, _ := json.Marshal(entries)
	rows, err := a.control.QueryContext(ctx, `SELECT h.record_hash,h.record_id FROM lake_admission.heads h
 JOIN jsonb_to_recordset($3::jsonb) AS i(record_hash TEXT,record_id TEXT) ON i.record_hash=h.record_hash
 WHERE h.namespace=$1 AND h.scope=$2`, a.namespace, scope, string(wire))
	if err != nil {
		return err
	}
	existing := map[string]string{}
	for rows.Next() {
		var hash, id string
		if err = rows.Scan(&hash, &id); err != nil {
			rows.Close()
			return err
		}
		existing[hash] = id
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	missing := make([]string, 0, len(entries))
	for _, entry := range entries {
		if id, ok := existing[entry.RecordHash]; ok {
			if id != entry.RecordID {
				return ErrEvidence
			}
			continue
		}
		missing = append(missing, entry.RecordID)
	}
	if len(missing) == 0 {
		return nil
	}
	files, routed, err := a.bulkHeadFiles(ctx, c, scope, uuid, partitions, missing)
	if err != nil {
		return err
	}
	if routed && len(files) == 0 {
		return nil
	}
	heads, err := a.store.bulkHeads(ctx, c, missing, files)
	if err != nil {
		return err
	}
	seeds := make([]bulkHeadSeed, 0, len(heads))
	for _, id := range missing {
		if head, ok := heads[id]; ok {
			seeds = append(seeds, bulkHeadSeed{RecordHash: hashString(id), RecordID: id, Revision: head.Revision})
		}
	}
	if len(seeds) == 0 {
		return nil
	}
	wire, _ = json.Marshal(seeds)
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var tenant, collection string
	if err = tx.QueryRowContext(ctx, `SELECT tenant,collection FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`, a.namespace, scope).Scan(&tenant, &collection); err != nil {
		return err
	}
	if tenant != c.TenantID || collection != c.CollectionID {
		return ErrEvidence
	}
	if err = tx.QueryRowContext(ctx, `SELECT state FROM lake_admission.bulk_imports WHERE namespace=$1 AND scope=$2`, a.namespace, scope).Scan(&state); err != nil {
		return err
	}
	if state != "published" {
		return ErrBulkImportActive
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.heads(namespace,scope,record_hash,record_id,admitted_revision,published_revision,payload_revision)
 SELECT $1,$2,i.record_hash,i.record_id,i.revision,i.revision,i.revision
 FROM jsonb_to_recordset($3::jsonb) AS i(record_hash TEXT,record_id TEXT,revision BIGINT)
 ON CONFLICT DO NOTHING`, a.namespace, scope, string(wire))
	if err != nil {
		return err
	}
	return tx.Commit()
}

// A missing PostgreSQL head has never been touched by ordinary admission.
// Its base revision (including an imported tombstone or a missing ID) is still
// the one in the verified import. A concurrent admission that seeds it first
// wins the existing INSERT ON CONFLICT fence. Physical maintenance can move
// or reclaim the original objects without changing the base revision.
func (a *Admission) bulkHeadFiles(ctx context.Context, c jsonprofile.Collection, scope, uuid string, partitions int, ids []string) ([]string, bool, error) {
	if partitions < 1 || partitions > 256 || partitions&(partitions-1) != 0 || a.store.load == nil {
		return nil, false, nil
	}
	name, err := tableName(c)
	if err != nil {
		return nil, false, err
	}
	current, err := a.store.load(ctx, name)
	if err != nil || !validSnapshot(current) || current.TableUUID != uuid || current.SnapshotID == 0 {
		return nil, false, ctx.Err()
	}
	paths := make([]string, len(ids))
	for i, id := range ids {
		paths[i] = fmt.Sprintf("part-%06d.parquet", bulkRecordPartition(id, partitions))
	}
	rows, err := a.control.QueryContext(ctx, `SELECT native_path,digest FROM lake_admission.bulk_import_segments
 WHERE namespace=$1 AND scope=$2 AND path=ANY($3::text[]) AND state='published' ORDER BY path`, a.namespace, scope, paths)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var files []string
	for rows.Next() {
		var file, digest string
		if err = rows.Scan(&file, &digest); err != nil {
			return nil, false, err
		}
		if len(digest) != 64 || filepath.Base(file) != digest+".parquet" || !retentionPayloadPath(current.MetadataLocation, file) {
			return nil, false, nil
		}
		files = append(files, file)
	}
	if err = rows.Err(); err != nil {
		return nil, false, err
	}
	return files, true, nil
}
