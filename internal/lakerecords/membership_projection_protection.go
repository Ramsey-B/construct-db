package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// MembershipProjectionCut binds one source-validated publication descriptor to
// the exact Iceberg snapshot used by a nomination. Replacement may publish a
// newer generation concurrently; this cut never changes underneath the query.
type MembershipProjectionCut struct {
	Published PublishedMembershipProjection
	Snapshot  TableSnapshot
	token     string
	owner     *Admission
}

func (c MembershipProjectionCut) Valid() bool {
	return c.owner != nil && c.Published.Projection.Complete() && identifier.MatchString(c.Published.Table) &&
		validSnapshot(c.Snapshot) && c.Snapshot.TableUUID == c.Published.Projection.Projection.TableUUID &&
		fmtSnapshot(c.Snapshot.SnapshotID) == c.Published.Projection.Projection.Snapshot && c.token != ""
}

func scanPublishedMembershipProjection(row *sql.Row, namespace, tenant string) (PublishedMembershipProjection, error) {
	var out PublishedMembershipProjection
	var wire []byte
	err := row.Scan(&out.Table, &out.Projection.Generation, &out.Projection.Projection.TableUUID,
		&out.Projection.Projection.Snapshot, &out.Projection.SourceProof, &out.Projection.Rows,
		&out.Projection.Objects, &out.Projection.Layout, &out.Projection.Extraction,
		&out.Projection.Normalization, &out.Projection.DigestKeyID, &wire)
	if err != nil {
		return out, err
	}
	out.Projection.Tenant, out.Projection.Namespace = tenant, namespace
	if json.Unmarshal(wire, &out.Projection.Sources) != nil || !identifier.MatchString(out.Table) || !out.Projection.Complete() {
		return PublishedMembershipProjection{}, ErrEvidence
	}
	return out, nil
}

// CaptureMembershipProjectionCut takes a repeatable-read view of both the
// descriptor and all coverage rows, then installs protection before consulting
// the external catalog. A source rollover immediately after commit is safe: the
// captured old generation remains internally consistent and physically pinned.
func (a *Admission) CaptureMembershipProjectionCut(ctx context.Context, tenant string, load LoadTableSnapshot) (MembershipProjectionCut, error) {
	var out MembershipProjectionCut
	if a == nil || a.control == nil || tenant == "" || load == nil {
		return out, ErrEvidence
	}
	token, err := protectionToken()
	if err != nil {
		return out, err
	}
	tx, err := a.control.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	published, err := scanPublishedMembershipProjection(tx.QueryRowContext(ctx, `SELECT table_name,generation,table_uuid,snapshot_id,source_proof,
rows,objects,layout,extraction_version,normalization_version,digest_key_id,sources
FROM lake_admission.membership_projections WHERE namespace=$1 AND tenant=$2 FOR SHARE`, a.namespace, tenant), a.namespace, tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return out, fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return out, err
	}
	current, err := membershipProjectionSources(ctx, tx, a.namespace, tenant)
	if err != nil || !published.Projection.Covers(current) {
		return out, errors.Join(err, fieldvalue.ErrIncompleteCoverage)
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.membership_projection_pins p
WHERE p.namespace=$1 AND p.tenant=$2 AND p.until_at<=clock_timestamp()
AND NOT EXISTS(SELECT 1 FROM lake_admission.membership_projection_uses u
 WHERE u.namespace=p.namespace AND u.token=p.token)`, a.namespace, tenant); err != nil {
		return out, err
	}
	var pins int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.membership_projection_pins
WHERE namespace=$1 AND tenant=$2`, a.namespace, tenant).Scan(&pins); err != nil {
		return out, err
	}
	if pins >= MaxProtectedCuts {
		return out, ErrBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_pins
(namespace,tenant,token,table_name,table_uuid,snapshot_id) VALUES($1,$2,$3,$4,$5,$6)`,
		a.namespace, tenant, token, published.Table, published.Projection.Projection.TableUUID,
		published.Projection.Projection.Snapshot); err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	loaded, err := load(ctx, published.Table)
	if err != nil || loaded.TableUUID != published.Projection.Projection.TableUUID {
		_ = a.releaseMembershipProjectionPin(context.Background(), token)
		return MembershipProjectionCut{}, errors.Join(err, ErrQueryVisibility)
	}
	want, parseErr := strconv.ParseInt(published.Projection.Projection.Snapshot, 10, 64)
	if parseErr != nil || want <= 0 {
		_ = a.releaseMembershipProjectionPin(context.Background(), token)
		return MembershipProjectionCut{}, ErrEvidence
	}
	loaded.SnapshotID = want
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_pins
SET metadata_location=$3 WHERE namespace=$1 AND token=$2 AND metadata_location IS NULL
AND until_at>clock_timestamp()`, a.namespace, token, loaded.MetadataLocation)
	if err != nil {
		_ = a.releaseMembershipProjectionPin(context.Background(), token)
		return MembershipProjectionCut{}, err
	}
	if changed, rowsErr := result.RowsAffected(); rowsErr != nil || changed != 1 {
		_ = a.releaseMembershipProjectionPin(context.Background(), token)
		return MembershipProjectionCut{}, errors.Join(rowsErr, ErrQueryCut)
	}
	return MembershipProjectionCut{Published: published, Snapshot: loaded, token: token, owner: a}, nil
}

func (a *Admission) beginMembershipProjectionUse(ctx context.Context, cut MembershipProjectionCut) (string, error) {
	if !cut.Valid() || cut.owner != a {
		return "", ErrEvidence
	}
	execution, err := protectionToken()
	if err != nil {
		return "", err
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	var token string
	err = tx.QueryRowContext(ctx, `SELECT token FROM lake_admission.membership_projection_pins
WHERE namespace=$1 AND token=$2 AND tenant=$3 AND table_name=$4 AND table_uuid=$5 AND snapshot_id=$6
AND metadata_location=$7 AND until_at>clock_timestamp() FOR UPDATE`, a.namespace, cut.token,
		cut.Published.Projection.Tenant, cut.Published.Table, cut.Snapshot.TableUUID,
		fmtSnapshot(cut.Snapshot.SnapshotID), cut.Snapshot.MetadataLocation).Scan(&token)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrQueryCut
	}
	if err != nil {
		return "", err
	}
	var uses int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.membership_projection_uses
WHERE namespace=$1 AND token=$2`, a.namespace, cut.token).Scan(&uses); err != nil {
		return "", err
	}
	if uses >= maxCutExecutions {
		return "", ErrBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.membership_projection_uses
(namespace,token,execution) VALUES($1,$2,$3)`, a.namespace, cut.token, execution); err != nil {
		return "", err
	}
	return execution, tx.Commit()
}

func (a *Admission) finishMembershipProjectionUse(cut MembershipProjectionCut, execution string) error {
	if execution == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `DELETE FROM lake_admission.membership_projection_uses
WHERE namespace=$1 AND token=$2 AND execution=$3`, a.namespace, cut.token, execution)
	return err
}

func (a *Admission) releaseMembershipProjectionPin(ctx context.Context, token string) error {
	if token == "" {
		return ErrEvidence
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_pins SET until_at='-infinity'
WHERE namespace=$1 AND token=$2`, a.namespace, token)
	return err
}

func (a *Admission) ReleaseMembershipProjectionCut(ctx context.Context, cut MembershipProjectionCut) error {
	if !cut.Valid() || cut.owner != a {
		return ErrEvidence
	}
	return a.releaseMembershipProjectionPin(ctx, cut.token)
}

func (a *Admission) UseMembershipProjectionCut(ctx context.Context, cut MembershipProjectionCut,
	read func(context.Context, TableSnapshot) error) (result error) {
	if read == nil {
		return ErrEvidence
	}
	execution, err := a.beginMembershipProjectionUse(ctx, cut)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, a.finishMembershipProjectionUse(cut, execution)) }()
	return read(ctx, cut.Snapshot)
}
