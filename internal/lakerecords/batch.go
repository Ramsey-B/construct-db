package lakerecords

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

// Hard per-call limits, not an automatic batcher or a queue capacity policy.
// Input includes identity/operation bytes; staged bytes additionally include the
// serialized profile. Engine memory and stored-head reads need separate budgets.
const (
	MaxBatchRecords     = 128
	MaxBatchInputBytes  = 8 << 20
	MaxBatchStagedBytes = 32 << 20
)

var ErrBatchLimit = errors.New("batch exceeds record or byte limit")

// A large record owns a single batch. Callers validate each record against the
// per-record ceiling before using this rule.
func withinBatchBytes(records int, bytes int64) bool {
	return records == 1 || bytes <= MaxBatchInputBytes
}

func (s *Store) ownBatch(input []Mutation) ([]Mutation, error) {
	if len(input) == 0 || len(input) > MaxBatchRecords {
		return nil, ErrBatchLimit
	}
	seen := make(map[string]bool, len(input))
	size := 0
	for _, m := range input {
		if err := s.validate(m); err != nil {
			return nil, err
		}
		if m.external != nil && len(input) != 1 {
			return nil, ErrBatchLimit
		}
		if m.Key.Collection != input[0].Key.Collection {
			return nil, errors.New("batch must contain one tenant and collection")
		}
		if seen[m.Key.RecordID] {
			return nil, errors.New("batch must contain distinct record IDs")
		}
		seen[m.Key.RecordID] = true
		size += len(m.Raw) + len(m.Key.TenantID) + len(m.Key.CollectionID) + len(m.Key.RecordID) + len(m.OperationID)
		if !withinBatchBytes(len(input), int64(size)) {
			return nil, ErrBatchLimit
		}
	}
	owned := make([]Mutation, len(input))
	for i, m := range input {
		owned[i] = m
		owned[i].Raw = bytes.Clone(m.Raw)
	}
	return owned, nil
}

// ApplyBatch atomically publishes the non-replayed mutations in one collection.
// All preconditions are checked before DML, on one transaction snapshot. One
// parameterized staging insert and one MERGE replace per-record lake writes.
// Results preserve input order; errors return no partial acknowledgments.
// Existing current-head replays are not rewritten. A read-only replay need not
// create a commit. There is no cross-collection atomicity or historical receipt
// guarantee here; admission and ownership ordering belong above this boundary.
func (s *Store) ApplyBatch(ctx context.Context, input []Mutation) ([]Result, error) {
	mutations, err := s.ownBatch(input)
	if err != nil {
		return nil, err
	}
	batch, err := s.beginMutationBatch(ctx, mutations)
	if err != nil {
		return nil, err
	}
	defer batch.close()
	return s.applyMutationBatch(ctx, batch, mutations, nil)
}

type mutationBatch struct {
	db      *sql.DB
	tx      *sql.Tx
	release func()
	heads   map[string]Record
}

func (b *mutationBatch) close() {
	_ = b.tx.Rollback()
	b.release()
}

// The admission planner and the conditional MERGE share these validated
// heads on one native transaction. Durable plans must still precede any DML.
func (s *Store) beginMutationBatch(ctx context.Context, mutations []Mutation) (*mutationBatch, error) {
	c := mutations[0].Key.Collection
	table, _ := s.table(c)
	external := s.externalPayloads != nil
	prepared := mutations[0].external // An external payload owns a singleton batch.
	if prepared != nil {
		physical, _ := tableName(c)
		current, err := s.load(ctx, physical)
		if err != nil {
			return nil, err
		}
		if current.TableUUID != prepared.tableUUID {
			return nil, ErrConflict
		}
	}
	done := publicationPhase(ctx, "batch.open", len(mutations))
	db, release, err := s.publicationDB(ctx, true)
	done()
	if err != nil {
		return nil, err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		release()
		return nil, err
	}
	done = publicationPhase(ctx, "batch.heads", len(mutations))
	heads, err := readMutationHeadsWithPayloads(ctx, tx, table, nil, c, mutations, external)
	done()
	batch := &mutationBatch{db: db, tx: tx, release: release, heads: heads}
	if err != nil {
		batch.close()
		return nil, err
	}
	return batch, nil
}

func (s *Store) applyMutationBatch(ctx context.Context, batch *mutationBatch, mutations []Mutation, saveLiveDelta func(int64) error) ([]Result, error) {
	c := mutations[0].Key.Collection
	table, _ := s.table(c)
	external := s.externalPayloads != nil
	prepared := mutations[0].external
	db, tx, heads := batch.db, batch.tx, batch.heads
	results := make([]Result, len(mutations))
	pending := make([]Mutation, 0, len(mutations))
	for i, m := range mutations {
		head, found := heads[m.Key.RecordID]
		results[i].Revision = m.ExpectedRevision + 1
		if found && head.OperationID == m.OperationID {
			if !replay(head, m) {
				return nil, ErrConflict
			}
			results[i].Replayed = true
			continue
		}
		if (!found && m.ExpectedRevision != 0) || (found && head.Revision != m.ExpectedRevision) {
			return nil, ErrConflict
		}
		pending = append(pending, m)
	}
	if len(pending) == 0 {
		return results, nil
	}
	// A full re-execution can recover the previously saved count via the
	// writer journal. Partial replay cannot derive a new count from a mixture
	// of pre- and post-DML heads.
	if saveLiveDelta != nil && len(pending) == len(mutations) {
		var delta int64
		for _, m := range pending {
			if old, found := heads[m.Key.RecordID]; found && !old.Deleted {
				delta--
			}
			if !m.Delete {
				delta++
			}
		}
		if err := saveLiveDelta(delta); err != nil {
			return nil, err
		}
	}
	done := publicationPhase(ctx, "batch.stage", len(pending))
	var err error
	// Explicit types also handle all-delete batches whose raw/profile are nil.
	var stageLengthColumn, lengthParam string
	if external {
		stageLengthColumn = ", external_payload_bytes_v1 BIGINT"
		lengthParam = ",?"
	}
	if _, err = tx.ExecContext(ctx, `CREATE TEMP TABLE lake_batch_input (
		tenant_id VARCHAR, collection_id VARCHAR, record_id VARCHAR, revision BIGINT,
		operation_id VARCHAR, deleted BOOLEAN, raw_bytes BLOB, content_hash VARCHAR,
		profile_json BLOB, expected_revision BIGINT`+stageLengthColumn+`)`); err != nil {
		return nil, err
	}
	args := make([]any, 0, len(pending)*10)
	var summaries []jsonprofile.Summary
	summaryByID := map[string]jsonprofile.Summary{}
	stagedBytes := 0
	stagedLimit := MaxBatchStagedBytes
	if len(pending) == 1 {
		// The projected stage can carry a second copy of the raw value.
		stagedLimit = max(stagedLimit, 2*len(pending[0].Raw)+(4<<20))
	}
	for _, m := range pending {
		var profile []byte
		if !m.Delete {
			var summary jsonprofile.Summary
			if m.external != nil {
				summary = m.external.profile
			} else {
				p, e := jsonprofile.New(recordProfileSource(m), s.limits)
				if e != nil {
					return nil, e
				}
				// Incomplete evidence does not invalidate opaque raw storage.
				_ = p.Observe(m.Raw)
				summary = p.Summary()
			}
			summaries = append(summaries, summary)
			summaryByID[m.Key.RecordID] = summary
			profile, err = json.Marshal(summary)
			if err != nil {
				return nil, err
			}
		}
		stagedBytes += len(m.Raw) + len(profile) + len(c.TenantID) + len(c.CollectionID) + len(m.Key.RecordID) + len(m.OperationID) + 64 + 17
		if stagedBytes > stagedLimit {
			return nil, ErrBatchLimit
		}
		var raw any = m.Raw
		if m.external != nil {
			// External rows must carry SQL NULL, distinct from an empty BLOB.
			raw = nil
		}
		args = append(args, c.TenantID, c.CollectionID, m.Key.RecordID, m.ExpectedRevision+1, m.OperationID, m.Delete, raw, m.contentDigest(), profile, m.ExpectedRevision)
		if external {
			var length sql.NullInt64
			if m.external != nil {
				length = sql.NullInt64{Int64: m.external.payload.size, Valid: true}
			}
			args = append(args, length)
		}
	}
	values := strings.TrimSuffix(strings.Repeat("(?,?,?,?,?,?,?,?,?,?"+lengthParam+"),", len(pending)), ",")
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake_batch_input VALUES "+values, args...); err != nil {
		return nil, err
	}
	done()
	done = publicationPhase(ctx, "batch.layout", len(pending))
	layout, err := s.projectionLayout(ctx, tx, table, summaries)
	done()
	if err != nil {
		return nil, err
	}
	if len(layout) > 0 {
		for _, m := range pending {
			stagedBytes += len(m.Raw) + len(layout)*80
		}
		if stagedBytes > stagedLimit {
			return nil, ErrBatchLimit
		}
	}
	done = publicationPhase(ctx, "batch.projections", len(pending))
	stage, err := stageProjections(ctx, tx, layout, pending, summaryByID)
	done()
	if err != nil {
		return nil, err
	}
	var extraSet, extraColumns, extraValues string
	if external {
		const column = "external_payload_bytes_v1"
		extraSet, extraColumns, extraValues = ","+column+"=source."+column, ","+column, ",source."+column
	}
	for _, p := range layout {
		for _, col := range []string{p.Alias, p.Alias + "_s", p.Alias + "_h"} {
			extraSet += "," + col + "=source." + col
			extraColumns += "," + col
			extraValues += ",source." + col
		}
	}
	done = publicationPhase(ctx, "batch.merge", len(pending))
	// The source is a bounded, immutable set of distinct identities. Exposing
	// that same set as a static target predicate permits Iceberg file/partition
	// pruning; a dynamic join alone need not reach the scan. Do not filter by
	// revision here: an existing stale revision must not become an INSERT.
	mergeIDs := make([]any, len(pending))
	for i, m := range pending {
		mergeIDs[i] = m.Key.RecordID
	}
	changed, err := tx.ExecContext(ctx, `MERGE INTO `+table+` AS target USING `+stage+` AS source
		ON target.tenant_id=source.tenant_id AND target.collection_id=source.collection_id AND target.record_id=source.record_id
		AND target.record_id IN (`+strings.TrimSuffix(strings.Repeat("?,", len(pending)), ",")+`)
		WHEN MATCHED AND target.revision=source.expected_revision THEN UPDATE SET
			revision=source.revision, operation_id=source.operation_id, deleted=source.deleted,
			raw_bytes=source.raw_bytes, content_hash=source.content_hash, profile_json=source.profile_json, projection_complete=false`+extraSet+`
		WHEN NOT MATCHED AND source.expected_revision=0 THEN INSERT
			(tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete`+extraColumns+`)
			VALUES (source.tenant_id,source.collection_id,source.record_id,source.revision,source.operation_id,source.deleted,source.raw_bytes,source.content_hash,source.profile_json,false`+extraValues+`)`, mergeIDs...)
	done()
	if err != nil {
		return nil, err
	}
	if count, e := changed.RowsAffected(); e != nil || count != int64(len(pending)) {
		return nil, fmt.Errorf("%w: affected rows %d, expected %d (%v)", ErrEvidence, count, len(pending), e)
	}
	done = publicationPhase(ctx, "batch.commit", len(pending))
	commitErr := tx.Commit()
	done()
	if s.sessions != nil && commitErr != nil {
		// Verification may reconcile a lost successful response. Even then the
		// writer's transaction state is unknown; never reuse that instance.
		db.Close()
		s.sessions.writer = nil
	}
	// Committed temporary stages outlive a transaction in a reused engine. Drop
	// only these adapter-owned tables; any cleanup failure discards the worker's
	// engines and leaves the operation pending for ordinary reconciliation.
	if s.sessions != nil && commitErr == nil {
		done = publicationPhase(ctx, "batch.cleanup", len(pending))
		_, cleanupErr := db.ExecContext(ctx, "DROP TABLE IF EXISTS lake_batch_projected; DROP TABLE IF EXISTS lake_projection_values; DROP TABLE lake_batch_input")
		done()
		if cleanupErr != nil {
			return nil, fmt.Errorf("%w: committed stage cleanup failed: %v", ErrUnknown, cleanupErr)
		}
	}
	// Capture the current pointer independently from the writer, then verify the
	// immutable snapshot. A reused attached Iceberg catalog can retain transaction
	// reachability state across table evolution; explicit metadata/snapshot scans
	// have the same stable-cut semantics as ordinary multi-collection queries.
	verifySource := table
	var verifySourceArgs []any
	var verifyErr error
	var verifiedSnapshot TableSnapshot
	if s.load != nil {
		done = publicationPhase(ctx, "verify.capture", len(mutations))
		physical, _ := tableName(c)
		var snapshot TableSnapshot
		snapshot, verifyErr = s.load(ctx, physical)
		done()
		if verifyErr == nil {
			verifiedSnapshot = snapshot
			if snapshot.SnapshotID == 0 || (prepared != nil && snapshot.TableUUID != prepared.tableUUID) {
				verifyErr = ErrEvidence
			} else {
				verifySource = "iceberg_scan(?,snapshot_from_id:=?)"
				verifySourceArgs = []any{snapshot.MetadataLocation, snapshot.SnapshotID}
			}
		}
	}
	// Independent reader and fresh transaction; one statement verifies the batch
	// against the captured cut, not a mixture of individually observed heads.
	done = publicationPhase(ctx, "verify.open", len(mutations))
	var verifyDB *sql.DB
	var verifyRelease func()
	if verifyErr == nil {
		verifyDB, verifyRelease, verifyErr = s.publicationDB(ctx, false)
	}
	done()
	if verifyErr == nil {
		defer verifyRelease()
		verifyTx, err := verifyDB.BeginTx(ctx, nil)
		if err != nil {
			return nil, fmt.Errorf("%w: verification transaction: %v", ErrUnknown, err)
		}
		defer verifyTx.Rollback()
		done = publicationPhase(ctx, "verify.heads", len(mutations))
		heads, verifyErr = readMutationHeadsWithPayloads(ctx, verifyTx, verifySource, verifySourceArgs, c, mutations, external)
		done()
		if verifyErr == nil {
			for _, m := range mutations {
				if !replay(heads[m.Key.RecordID], m) {
					h, exists := heads[m.Key.RecordID]
					verifyErr = fmt.Errorf("%w: committed head match exists=%t revision=%t operation=%t deletion=%t raw=%t", ErrEvidence, exists, h.Revision == m.ExpectedRevision+1, h.OperationID == m.OperationID, h.Deleted == m.Delete, h.external == m.payload() && bytes.Equal(h.Raw, m.Raw))
					break
				}
			}
			if verifyErr == nil {
				done = publicationPhase(ctx, "verify.projections", len(pending))
				verifyErr = verifyProjectionsFrom(ctx, verifyTx, verifySource, verifySourceArgs, layout, pending, summaryByID)
				done()
			}
			if verifyErr == nil {
				if s.load != nil {
					for i := range results {
						results[i].verifiedSnapshot = &verifiedSnapshot
					}
				}
				return results, nil
			}
		}
	}
	// Never extend a canceled caller's deadline, blindly rebase, or return partial
	// success. An external durable admission layer must reconcile unknown outcomes.
	return nil, fmt.Errorf("%w: commit=%v verification=%v", ErrUnknown, commitErr, verifyErr)
}
