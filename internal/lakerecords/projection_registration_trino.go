package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
)

func (p *TrinoProjectionRegistrar) names(s projectionRegistration) (catalog, schema, table string, err error) {
	parts := strings.Split(p.remote.reader.admission.store.prefix, ".")
	if len(parts) != 2 || !identifier.MatchString(parts[0]) || !identifier.MatchString(parts[1]) || !identifier.MatchString(s.Table) || s.Origin != p.remote.origin {
		return "", "", "", ErrEvidence
	}
	return parts[0], parts[1], `"` + parts[0] + `"."` + parts[1] + `"."` + s.Table + `"`, nil
}

func (p *TrinoProjectionRegistrar) query(ctx context.Context, use *trinoQueryUse, statement string) (trino.Result, error) {
	if err := use.begin(ctx, statement); err != nil {
		return trino.Result{}, err
	}
	r, err := p.remote.client.QueryRegistered(ctx, statement, func(reg trino.QueryRegistration) error { return use.observe(ctx, reg) })
	use.ordinal++
	return r, err
}

func (p *TrinoProjectionRegistrar) loadOwned(ctx context.Context, s projectionRegistration) (snapshot TableSnapshot, exists bool, err error) {
	_, _, _, err = p.names(s)
	if err != nil {
		return snapshot, false, err
	}
	// Only the authoritative REST catalog's explicit 404 proves absence.
	// Engine information_schema / metadata caches cannot authorize file GC.
	snapshot, err = p.remote.reader.load(ctx, s.Table)
	if errors.Is(err, ErrQueryTableNotFound) {
		return snapshot, false, nil
	}
	if err != nil || !validSnapshot(snapshot) || s.UUID != "" && s.UUID != snapshot.TableUUID {
		return snapshot, false, fmt.Errorf("native prepared UUID/snapshot: %w", errors.Join(ErrEvidence, err))
	}
	// A lost CREATE reply may precede our UUID checkpoint. Only our exact
	// root marker authorizes adopting that unique table name after recovery.
	if snapshot.registrationMarker != s.marker() {
		return snapshot, false, fmt.Errorf("native prepared ownership marker: %w", ErrEvidence)
	}
	if s.MetadataOwned {
		location, e := projectionNativeLocation(s.Artifact.Location)
		metadata, parseErr := url.Parse(snapshot.MetadataLocation)
		if e != nil || parseErr != nil || metadata.RawPath != "" || metadata.ForceQuery || metadata.String() != snapshot.MetadataLocation || strings.ContainsAny(metadata.Path, "\\\x00\r\n") || path.Clean(metadata.Path) != metadata.Path || strings.TrimSuffix(snapshot.registrationLocation, "/") != location || strings.TrimSuffix(snapshot.MetadataLocation, path.Base(metadata.Path)) != location+"/metadata/" {
			return snapshot, false, fmt.Errorf("native prepared metadata ownership: %w", ErrEvidence)
		}
	}
	return snapshot, true, nil
}

func (p *TrinoProjectionRegistrar) create(ctx context.Context, use *trinoQueryUse, s projectionRegistration, layout []queryspec.Projection) error {
	_, _, name, err := p.names(s)
	if err != nil {
		return err
	}
	columns, err := trino.ProjectionArtifactColumns(s.Artifact.Version, layout)
	if err != nil {
		return err
	}
	location, err := projectionNativeLocation(s.Artifact.Location)
	if err != nil || !s.MetadataOwned {
		return ErrEvidence
	}
	_, err = p.query(ctx, use, "CREATE TABLE "+name+" ("+columns+") COMMENT "+bulkSQLLiteral(s.marker())+" WITH(format='PARQUET',format_version=2,location="+bulkSQLLiteral(location)+")")
	return err
}

// Retirement uses the existing reclamation claim and remote-operation journal.
// It does not create another lease or let a worker timeout authorize deletion.
func (p *TrinoProjectionRegistrar) retireProjectionRegistration(ctx context.Context, claim projectionArtifactReclaim) error {
	a := p.remote.reader.admission
	var wire []byte
	if err := a.control.QueryRowContext(ctx, `SELECT native_binding FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2 AND state='deleting' AND attempt=$3`, a.namespace, claim.Location, claim.Attempt).Scan(&wire); err != nil {
		return err
	}
	var s projectionRegistration
	if json.Unmarshal(wire, &s) != nil || s.Artifact.Location != claim.Location || s.Origin != p.remote.origin {
		return ErrEvidence
	}
	// Older bindings did not reserve a private native directory. Never infer
	// deletion authority over catalog-assigned paths from an old UUID alone.
	if !s.MetadataOwned || p.cleanMetadata == nil {
		return ErrEvidence
	}
	if s.Retired {
		return nil
	}
	if s.Execution != "" {
		// An earlier unregister may have committed despite reply loss. Permanently
		// fence and prove its completion before inspecting/retrying the table.
		if err := a.retireTrinoQuery(ctx, s.Origin, s.Execution, p.remote.client.RetireRegistered); err != nil {
			return err
		}
	}
	use, err := p.beginRetirement(ctx, claim, &s)
	if err != nil {
		return err
	}
	defer p.closeUse(use)
	_, exists, err := p.loadOwned(ctx, s)
	if err != nil {
		return err
	}
	if exists {
		catalog, schema, _, _ := p.names(s)
		if _, err = p.query(ctx, use, `CALL "`+catalog+`".system.unregister_table(schema_name => `+bulkSQLLiteral(schema)+`,table_name => `+bulkSQLLiteral(s.Table)+`)`); err != nil {
			return err
		}
		if _, exists, err = p.loadOwned(ctx, s); err != nil || exists {
			return errors.Join(ErrEvidence, err)
		}
	}
	if err = a.retireTrinoQuery(ctx, s.Origin, use.id, p.remote.client.RetireRegistered); err != nil {
		return err
	}
	clean, err := p.cleanMetadata(ctx, s.Artifact.Location)
	if err != nil {
		return err
	}
	if !clean {
		return ErrBackpressure // Bounded page; existing owner schedules the next.
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = a.releaseRegistrationExecution(ctx, tx, use.id); err != nil {
		return err
	}
	s.Retired, s.Ready, s.Execution, s.Pending = true, false, "", nil
	res, err := tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$5::jsonb WHERE namespace=$1 AND location=$2 AND state='deleting' AND attempt=$3 AND native_binding->>'execution'=$4`, a.namespace, claim.Location, claim.Attempt, use.id, s.wire())
	if err = trinoQueryAffected(res, err); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *TrinoProjectionRegistrar) beginRetirement(ctx context.Context, claim projectionArtifactReclaim, s *projectionRegistration) (*trinoQueryUse, error) {
	deadline, bounded := ctx.Deadline()
	if !bounded || time.Until(deadline) <= 0 {
		return nil, ErrEvidence
	}
	a := p.remote.reader.admission
	id, err := protectionToken()
	if err != nil {
		return nil, err
	}
	u := &trinoQueryUse{a: a, id: id, origin: s.Origin, binding: hashString("retire\x00" + claim.Location)}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var found string
	if err = tx.QueryRowContext(ctx, `SELECT location FROM lake_admission.projection_artifact_objects WHERE namespace=$1 AND location=$2 AND state='deleting' AND attempt=$3 AND native_binding=$4::jsonb FOR UPDATE`, a.namespace, claim.Location, claim.Attempt, s.wire()).Scan(&found); err != nil {
		return nil, err
	}
	if err = a.releaseRegistrationExecution(ctx, tx, s.Execution); err != nil {
		return nil, err
	}
	if err = a.projectionAppendStopped(ctx, tx, *s); err != nil {
		return nil, err
	}
	s.AppendOwner = ""
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_query_executions(namespace,id,pin,origin,binding,deadline,state,retained) VALUES($1,$2,'',$3,$4,clock_timestamp()+$5*interval '1 millisecond','active',true)`, a.namespace, id, u.origin, u.binding, max(int64(1), time.Until(deadline).Milliseconds())); err != nil {
		return nil, err
	}
	s.Execution = id
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.projection_artifact_objects SET native_binding=$3::jsonb WHERE namespace=$1 AND location=$2`, a.namespace, claim.Location, s.wire()); err != nil {
		return nil, err
	}
	return u, tx.Commit()
}
