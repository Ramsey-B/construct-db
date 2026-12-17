package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/queryspec"
)

// lookupPrepared never waits for registration or follows a newer artifact.
// The caller must enroll the captured cut in remote-use protection before any
// query executes; expired captures cannot authorize using these descriptors.
func (r *TrinoQueryReader) lookupPrepared(ctx context.Context, cut QueryCut, name string, raw trino.TableName) (*trino.PreparedQuerySource, *projectionRegistration, error) {
	snapshot := cut.tables[name]
	artifact := snapshot.projectionArtifact
	if artifact == nil {
		return nil, nil, nil
	}
	if !validProjectionArtifact(*artifact, snapshot) {
		return nil, nil, ErrEvidence
	}
	a := r.reader.admission
	var wire []byte
	err := a.control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND scope=$2 AND location=$3 AND state IN ('current','reclaim') AND unit_id=''`, a.namespace, scopeKey(jsonprofile.Collection{TenantID: cut.tenant, CollectionID: name}), artifact.Location).Scan(&wire)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(wire) == 0 {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var s projectionRegistration
	if json.Unmarshal(wire, &s) != nil {
		return nil, nil, ErrEvidence
	}
	if !s.Ready {
		return nil, nil, nil
	}
	if s.Artifact != *artifact || s.Origin != r.origin || s.Retired || s.Pending != nil || s.AppendOwner != "" || !identifier.MatchString(s.Table) || len(s.UUID) != 36 || s.Snapshot <= 0 || s.Cursor != max(int64(1), artifact.FileCount) || s.Rows != artifact.RowCount || artifact.FileCount > 0 && s.Prefix != artifact.FilesHash {
		return nil, nil, ErrEvidence
	}
	return &trino.PreparedQuerySource{Table: trino.TableName{Catalog: raw.Catalog, Schema: raw.Schema, Table: s.Table}, SnapshotID: s.Snapshot, Artifact: *artifact, Layout: queryspec.CloneProjectionLayout(snapshot.projections), FieldContracts: snapshot.fieldContracts, Publication: snapshot.publication}, &s, nil
}

func (r *TrinoQueryReader) verifyPrepared(ctx context.Context, s projectionRegistration) error {
	p := &TrinoProjectionRegistrar{remote: r}
	native, exists, err := p.loadOwned(ctx, s)
	if err != nil || !exists || native.SnapshotID != s.Snapshot {
		return errors.Join(ErrEvidence, err)
	}
	return nil
}
