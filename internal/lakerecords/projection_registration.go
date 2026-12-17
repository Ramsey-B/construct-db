package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// Registration progress belongs to the existing immutable artifact owner, not
// another queue/lease protocol. Pending contains at most one exact native page.
// Execution refers to the existing qualified remote-operation journal. Expiry
// alone never permits another creator or physical deletion.
type projectionRegistration struct {
	Artifact      projectionArtifact          `json:"artifact"`
	Origin        string                      `json:"origin"`
	Table         string                      `json:"table"`
	UUID          string                      `json:"uuid"`
	Snapshot      int64                       `json:"snapshot"`
	Cursor        int64                       `json:"cursor"`
	Rows          int64                       `json:"rows"`
	Prefix        string                      `json:"prefix"`
	Execution     string                      `json:"execution"`
	AppendOwner   string                      `json:"append_owner,omitempty"`
	MetadataOwned bool                        `json:"metadata_owned,omitempty"`
	Ready         bool                        `json:"ready"`
	Retired       bool                        `json:"retired"`
	Pending       *projectionRegistrationPage `json:"pending,omitempty"`
}

type projectionRegistrationPage struct {
	Files             []BulkRegistrationFile `json:"files"`
	Cursor, Rows      int64
	Prefix, Operation string
	IdempotencyKey    string `json:"idempotency_key"`
}

// ProjectionArtifactReceipts inspects only these owned immutable objects. The
// returned HEAD receipts must preserve order, exact paths and row counts. Footer
// conversion and identity rechecking remain the native registrar's responsibility.
type ProjectionArtifactReceipts func(context.Context, []queryspec.ArtifactFile) ([]BulkRegistrationFile, error)

type TrinoProjectionRegistrar struct {
	remote        *TrinoQueryReader
	register      RegisterPreparedFiles
	receipts      ProjectionArtifactReceipts
	deleter       ProjectionArtifactDeleter
	cleanMetadata ProjectionMetadataCleaner
}

func NewTrinoProjectionRegistrar(remote *TrinoQueryReader, register RegisterPreparedFiles, receipts ProjectionArtifactReceipts, deleter ProjectionArtifactDeleter, clean ProjectionMetadataCleaner) (*TrinoProjectionRegistrar, error) {
	if remote == nil || remote.client == nil || register == nil || receipts == nil || deleter == nil || clean == nil {
		return nil, ErrEvidence
	}
	return &TrinoProjectionRegistrar{remote: remote, register: register, receipts: receipts, deleter: deleter, cleanMetadata: clean}, nil
}

func (p *TrinoProjectionRegistrar) DeleteProjectionArtifact(ctx context.Context, location string) error {
	return p.deleter.DeleteProjectionArtifact(ctx, location)
}

func (s projectionRegistration) wire() string { b, _ := json.Marshal(s); return string(b) }
func (s projectionRegistration) marker() string {
	b, _ := json.Marshal(s.Artifact)
	return "constructdb-prepared:" + hashString(string(b))
}

func (a *Admission) releaseRegistrationExecution(ctx context.Context, tx *sql.Tx, id string) error {
	if id == "" {
		return nil
	}
	var state string
	if err := tx.QueryRowContext(ctx, `SELECT state FROM lake_admission.trino_query_executions WHERE namespace=$1 AND id=$2 FOR UPDATE`, a.namespace, id).Scan(&state); err != nil {
		return err
	}
	if state != "closed" {
		return ErrBackpressure
	}
	_, err := tx.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET retained=false WHERE namespace=$1 AND id=$2`, a.namespace, id)
	return err
}

func (p *TrinoProjectionRegistrar) reserve(ctx context.Context, cut QueryCut, collection string, use *trinoQueryUse) (s projectionRegistration, err error) {
	a := p.remote.reader.admission
	snapshot, ok := cut.tables[collection]
	if !ok || snapshot.projectionArtifact == nil || !validProjectionArtifact(*snapshot.projectionArtifact, snapshot) {
		return s, ErrEvidence
	}
	artifact := *snapshot.projectionArtifact
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return s, err
	}
	defer tx.Rollback()
	if err = use.lock(ctx, tx); err != nil {
		return s, err
	}
	var wire []byte
	err = tx.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND scope=$2 AND location=$3 AND version=$4 AND table_uuid=$5 AND snapshot_id=$6 AND layout_hash=$7 AND unit_id='' AND state IN ('current','reclaim') FOR UPDATE`, a.namespace, scopeKey(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: collection}), artifact.Location, artifact.Version, artifact.TableUUID, artifact.SnapshotID, artifact.LayoutHash).Scan(&wire)
	if err != nil {
		return s, err
	}
	if len(wire) != 0 {
		if json.Unmarshal(wire, &s) != nil || s.Artifact != artifact || s.Origin != p.remote.origin || s.Retired {
			return s, ErrEvidence
		}
		if s.Ready {
			return s, tx.Commit()
		}
		if err = a.projectionAppendStopped(ctx, tx, s); err != nil {
			return s, err
		}
		s.AppendOwner = ""
		if err = a.releaseRegistrationExecution(ctx, tx, s.Execution); err != nil {
			return s, err
		}
	} else {
		s = projectionRegistration{Artifact: artifact, Origin: p.remote.origin, Table: "prepared_" + hashString(a.namespace + "\x00" + artifact.Location)[:54], Prefix: queryspec.ArtifactFilesSeed(artifact), MetadataOwned: true}
	}
	s.Execution = use.id
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_query_executions SET retained=true WHERE namespace=$1 AND id=$2`, a.namespace, use.id); err != nil {
		return s, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, artifact.Location, s.wire())
	if err != nil {
		return s, err
	}
	return s, tx.Commit()
}

func (p *TrinoProjectionRegistrar) checkpoint(ctx context.Context, use *trinoQueryUse, s projectionRegistration) error {
	a := p.remote.reader.admission
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = use.lock(ctx, tx); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$4::jsonb WHERE namespace=$1 AND location=$2 AND native_binding->>'execution'=$3 AND state IN ('current','reclaim')`, a.namespace, s.Artifact.Location, use.id, s.wire())
	if err = trinoQueryAffected(res, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *TrinoProjectionRegistrar) nextPage(ctx context.Context, s projectionRegistration) (*projectionRegistrationPage, error) {
	a := p.remote.reader.admission
	if s.Cursor < 0 || s.Cursor >= max(int64(1), s.Artifact.FileCount) || s.Rows < 0 || s.Rows > s.Artifact.RowCount || !countSummaryHexDigest(s.Prefix) {
		return nil, ErrEvidence
	}
	var files []queryspec.ArtifactFile
	if s.Artifact.FileCount == 0 {
		if s.Cursor != 0 {
			return nil, ErrEvidence
		}
		files = []queryspec.ArtifactFile{{Location: s.Artifact.Location, RowCount: s.Artifact.RowCount}}
	} else {
		rows, err := a.control.QueryContext(ctx, `SELECT ordinal,unit_id,unit_version,location,row_count FROM lake_admission.projection_artifact_files WHERE namespace=$1 AND root_location=$2 AND ordinal>$3 ORDER BY ordinal LIMIT 128`, a.namespace, s.Artifact.Location, s.Cursor)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ordinal int64
			var f queryspec.ArtifactFile
			if err = rows.Scan(&ordinal, &f.UnitID, &f.UnitVersion, &f.Location, &f.RowCount); err != nil {
				rows.Close()
				return nil, err
			}
			if ordinal != s.Cursor+int64(len(files))+1 || ordinal > s.Artifact.FileCount || !validProjectionArtifactLocation(f.Location) || !countSummaryHexDigest(f.UnitID) || !countSummaryHexDigest(f.UnitVersion) {
				rows.Close()
				return nil, ErrEvidence
			}
			files = append(files, f)
		}
		if err = errors.Join(rows.Err(), rows.Close()); err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, ErrEvidence
	}
	key, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	page := &projectionRegistrationPage{Cursor: s.Cursor, Rows: s.Rows, Prefix: s.Prefix, Operation: fmt.Sprintf("prepared_%s_%d", hashString(s.Artifact.Location)[:32], s.Cursor), IdempotencyKey: key.String()}
	for _, f := range files {
		if f.RowCount < 0 || f.RowCount > math.MaxInt64-page.Rows {
			return nil, ErrEvidence
		}
		page.Cursor++
		page.Rows += f.RowCount
		if s.Artifact.FileCount > 0 {
			page.Prefix = queryspec.ArtifactFilesPrefix(page.Prefix, f)
		}
	}
	if page.Cursor == max(int64(1), s.Artifact.FileCount) && (page.Rows != s.Artifact.RowCount || s.Artifact.FileCount > 0 && page.Prefix != s.Artifact.FilesHash) {
		return nil, ErrEvidence
	}
	page.Files, err = p.receipts(ctx, files)
	if err != nil {
		return nil, err
	}
	if len(page.Files) != len(files) {
		return nil, ErrEvidence
	}
	for i, f := range page.Files {
		if f.Source != files[i].Location || f.Rows != files[i].RowCount || f.Bytes <= 0 || f.ETag == "" || f.Partition != nil || !countSummaryHexDigest(f.Digest) {
			return nil, ErrEvidence
		}
	}
	return page, nil
}

// Prepare advances at most one native page. No query waits for this method:
// callers continue using the raw path until publication is ready. The original
// cut and its exact root protect every shared child throughout remote execution.
func (p *TrinoProjectionRegistrar) Prepare(ctx context.Context, cut QueryCut, collection string) (ready bool, err error) {
	if err = p.remote.reader.lifetime.enter(); err != nil {
		return false, err
	}
	defer p.remote.reader.lifetime.active.Done()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	r := p.remote
	use, err := r.reader.beginTrinoQuery(ctx, cut, r.origin, hashString("prepare\x00"+collection+"\x00"+cut.pin))
	if err != nil {
		return false, err
	}
	defer p.closeUse(use)
	s, err := p.reserve(ctx, cut, collection, use)
	if err != nil || s.Ready {
		if err != nil {
			return false, fmt.Errorf("reserve prepared root: %w", err)
		}
		return true, nil
	}
	native, exists, err := p.loadOwned(ctx, s)
	if err != nil {
		return false, fmt.Errorf("load prepared identity: %w", err)
	}
	if !exists {
		if s.UUID != "" {
			return false, ErrEvidence
		}
		if err = p.create(ctx, use, s, cut.tables[collection].projections); err != nil {
			return false, err
		}
		native, exists, err = p.loadOwned(ctx, s)
		if err != nil || !exists {
			return false, errors.Join(ErrEvidence, err)
		}
	}
	if s.UUID == "" {
		// Trino may CREATE an empty Iceberg table with an initial snapshot.
		// Snapshot zero is not the emptiness contract: prove no physical files
		// and recheck the unchanged native pointer before adopting its UUID/head.
		catalog, schema, _, e := p.names(s)
		if e != nil {
			return false, e
		}
		empty, e := p.query(ctx, use, `SELECT count(*) FROM "`+catalog+`"."`+schema+`"."`+s.Table+`$files"`)
		if e != nil {
			return false, e
		}
		if len(empty.Rows) != 1 || len(empty.Rows[0]) != 1 || string(empty.Rows[0][0]) != "0" {
			return false, fmt.Errorf("prepared creation contains files: %w", ErrEvidence)
		}
		confirmed, e := r.reader.load(ctx, s.Table)
		if e != nil || confirmed.TableUUID != native.TableUUID || confirmed.SnapshotID != native.SnapshotID || confirmed.MetadataLocation != native.MetadataLocation {
			return false, errors.Join(ErrEvidence, e)
		}
		s.UUID, s.Snapshot = native.TableUUID, native.SnapshotID
		if err = p.checkpoint(ctx, use, s); err != nil {
			return false, err
		}
	}
	if s.Pending == nil {
		if native.SnapshotID != s.Snapshot {
			return false, ErrEvidence
		}
		s.Pending, err = p.nextPage(ctx, s)
		if err != nil {
			return false, fmt.Errorf("bind prepared file page: %w", err)
		}
		if err = p.checkpoint(ctx, use, s); err != nil {
			return false, err
		}
	}
	// An unknown outcome retains exactly this predecessor and receipt page.
	if err = p.appendPage(ctx, use, &s); err != nil {
		return false, err
	}
	native, exists, err = p.loadOwned(ctx, s)
	request := bulkRegisterRequest{Table: s.Table, Operation: s.Pending.Operation, Mode: "existing_page", IdempotencyKey: s.Pending.IdempotencyKey, ExpectedUUID: s.UUID, ExpectedSnapshot: s.Snapshot, Files: s.Pending.Files}
	wire, _ := json.Marshal(request)
	if err != nil || !exists || native.SnapshotID <= 0 || native.registrationOperation != s.Pending.Operation || native.registrationProof != hashString(string(wire)) {
		return false, errors.Join(ErrEvidence, err)
	}
	s.Snapshot, s.Cursor, s.Rows, s.Prefix = native.SnapshotID, s.Pending.Cursor, s.Pending.Rows, s.Pending.Prefix
	s.Pending = nil
	s.Ready = s.Cursor == max(int64(1), s.Artifact.FileCount)
	if err = p.checkpoint(ctx, use, s); err != nil {
		return false, err
	}
	return s.Ready, nil
}

func (p *TrinoProjectionRegistrar) closeUse(use *trinoQueryUse) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = use.a.retireTrinoQuery(ctx, use.origin, use.id, p.remote.client.RetireRegistered)
}

// Run uses published artifact owners as its work inventory. It does not create
// another durable job queue, nor make ingestion wait for registration.
func (p *TrinoProjectionRegistrar) Run(ctx context.Context, poll time.Duration, observe func(error)) error {
	if poll < 10*time.Millisecond || poll > time.Minute {
		return ErrEvidence
	}
	a := p.remote.reader.admission
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var c jsonprofile.Collection
		var location string
		err := a.control.QueryRowContext(ctx, `SELECT c.tenant,c.collection,o.location FROM lake_admission.projection_artifact_objects o JOIN lake_admission.projection_artifacts d ON d.namespace=o.namespace AND d.location=o.location JOIN lake_admission.collections c ON c.namespace=o.namespace AND c.scope=o.scope WHERE o.namespace=$1 AND o.state='current' AND o.unit_id='' AND o.registration_check_at<=clock_timestamp() AND (o.native_binding IS NULL OR o.native_binding->>'ready'='false') ORDER BY o.registration_check_at,o.location LIMIT 1`, a.namespace).Scan(&c.TenantID, &c.CollectionID, &location)
		if err == nil {
			// Rotate stale, busy and failed roots too; one hot collection cannot
			// monopolize background registration. This timestamp is scheduling
			// only, never an ownership/cleanup authorization.
			_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET registration_check_at=clock_timestamp()+$3*interval '1 millisecond' WHERE namespace=$1 AND location=$2`, a.namespace, location, poll.Milliseconds())
		}
		if err == nil {
			var cut QueryCut
			cut, err = p.remote.reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if err == nil {
				if cut.tables[c.CollectionID].projectionArtifact != nil {
					_, err = p.Prepare(ctx, cut, c.CollectionID)
				}
				release, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				err = errors.Join(err, p.remote.reader.ReleaseCut(release, cut))
				cancel()
			}
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) && observe != nil {
			observe(err)
		}
		// Recovery is the existing remote journal, not a time-based release.
		if _, err := p.remote.Recover(ctx, 8); err != nil && observe != nil {
			observe(err)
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
