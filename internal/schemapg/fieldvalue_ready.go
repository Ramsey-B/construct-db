package schemapg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"jsonstorage/internal/backgroundwork"
	"jsonstorage/internal/fieldvalue"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// FieldValueCoverageReady is called inside the coverage-publication
// transaction. It gives deterministic relationship discovery a new immutable
// input revision after occurrence/posting coverage becomes complete. Earlier
// schema-only candidate runs remain audit history; failed predecessors are
// canceled so they cannot make readiness permanently terminal.
func (r *Repository) FieldValueCoverageReady(ctx context.Context, tx *sql.Tx, collection jsonprofile.Collection, revision string) error {
	if tx == nil || collection.Validate() != nil || len(revision) != 64 {
		return schemacatalog.ErrNotReady
	}
	return r.fieldValueCoverageReadyTx(ctx, tx, collection, revision)
}

func (r *Repository) fieldValueCoverageReadyTx(ctx context.Context, tx *sql.Tx, collection jsonprofile.Collection, revision string) error {
	generation, catalogID, err := r.readHeader(ctx, tx, collection)
	if err != nil {
		return err
	}
	profile, signatures, err := loadCatalogAutomation(ctx, tx, catalogID, generation.Profile.Source)
	if err != nil {
		return err
	}
	fingerprint, err := relationshipFingerprint(profile, signatures)
	if err != nil {
		return err
	}
	spec := relationshipCandidateSpec(profile, signatures, fingerprint,
		backgroundwork.Revision{Name: "field_value", Value: revision})
	jobID, err := spec.ID()
	if err != nil {
		return schemacatalog.ErrNotReady
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return schemacatalog.ErrNotReady
	}
	if _, err = tx.ExecContext(ctx, `UPDATE json_schema.background_jobs SET
state='canceled',lease_token='',lease_until=NULL,checkpoint_ref='',
last_error='superseded by complete field-value coverage',updated_at=now()
WHERE namespace=$1 AND tenant=$2 AND target=$3
AND kind IN ('relationship_candidates','relationship_candidates_signal')
AND policy_revision='automatic_relationships_v1' AND state='failed' AND job_id<>$4`,
		r.namespace, collection.TenantID, collection.CollectionID, jobID); err != nil {
		return err
	}
	_, err = r.enqueueTx(ctx, tx, spec, jobID, raw, 1, time.Now())
	return err
}

type completedFieldValueCoverage struct {
	scope      string
	collection jsonprofile.Collection
	identity   fieldvalue.CoverageIdentity
}

// RefreshFieldValueAutomation is a bounded startup reconciliation for coverage
// completed by an older binary or immediately before a process crash. New
// publications use the transactional callback above; deterministic job IDs make
// this repair safe across concurrent hosts and repeated startups.
func (r *Repository) RefreshFieldValueAutomation(ctx context.Context, limit int) (int, error) {
	if limit < 1 || limit > 10_000 {
		return 0, schemacatalog.ErrNotReady
	}
	rows, err := r.db.QueryContext(ctx, `SELECT w.scope,c.tenant,c.collection,
w.source_table_uuid,w.source_snapshot,w.derived_table_name,w.derived_table_uuid,w.derived_snapshot,
w.posting_table_name,w.posting_table_uuid,coalesce(w.posting_content_revision,w.posting_snapshot),
w.extraction_version,w.normalization_version,w.digest_key_id
FROM lake_admission.field_value_work w
JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND w.coverage_status='complete'
ORDER BY w.scope LIMIT $2`, r.namespace, limit)
	if err != nil {
		return 0, err
	}
	var completed []completedFieldValueCoverage
	for rows.Next() {
		var item completedFieldValueCoverage
		if err = rows.Scan(&item.scope, &item.collection.TenantID, &item.collection.CollectionID,
			&item.identity.Source.TableUUID, &item.identity.Source.Snapshot,
			&item.identity.Occurrences.Table, &item.identity.Occurrences.UUID, &item.identity.Occurrences.Snapshot,
			&item.identity.Postings.Table, &item.identity.Postings.UUID, &item.identity.Postings.Snapshot,
			&item.identity.ExtractionVersion, &item.identity.NormalizationVersion, &item.identity.DigestKeyID); err != nil {
			rows.Close()
			return 0, err
		}
		completed = append(completed, item)
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		return 0, err
	}
	for index, item := range completed {
		revision, revisionErr := item.identity.Revision()
		if revisionErr != nil {
			return index, revisionErr
		}
		tx, txErr := r.db.BeginTx(ctx, nil)
		if txErr != nil {
			return index, txErr
		}
		if txErr = r.fieldValueCoverageReadyTx(ctx, tx, item.collection, revision); txErr == nil {
			txErr = tx.Commit()
		}
		if txErr != nil {
			tx.Rollback()
			return index, txErr
		}
	}
	return len(completed), nil
}
