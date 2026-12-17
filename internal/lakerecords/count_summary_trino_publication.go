package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/fieldvalue"
)

const trinoSummaryPublicationDDL = `
CREATE TABLE IF NOT EXISTS lake_admission.trino_summary_publications (
 namespace TEXT NOT NULL,plan TEXT NOT NULL,
 definition BYTEA NOT NULL CHECK(octet_length(definition)<=65536),checksum TEXT NOT NULL,
 PRIMARY KEY(namespace,plan),
 FOREIGN KEY(namespace,plan) REFERENCES lake_admission.trino_summary_assemblies(namespace,plan)
);`

func (a *Admission) trinoSummaryPublication(ctx context.Context, q countSourceRowQuery, plan string) (out PublishedCountSummaryProjection, err error) {
	var wire []byte
	var checksum string
	err = q.QueryRowContext(ctx, `SELECT definition,checksum FROM lake_admission.trino_summary_publications WHERE namespace=$1 AND plan=$2`, a.namespace, plan).Scan(&wire, &checksum)
	if err != nil {
		return out, err
	}
	if len(wire) > 65536 || hashString(string(wire)) != checksum || json.Unmarshal(wire, &out) != nil || !out.Projection.Complete() || out.Projection.Namespace != a.namespace || out.Projection.Generation != "trino_"+plan || out.Projection.SourceSet == nil || out.Projection.SourceSet.Version != fieldvalue.CountSummaryScopeSourceSetVersion || out.Projection.SourceSet.ID != plan {
		return out, ErrEvidence
	}
	return out, nil
}

func trinoAssemblyProjection(p TrinoSummaryPlan, s TrinoSummaryAdmission, b TrinoSummaryAssembly) (PublishedCountSummaryProjection, error) {
	var out PublishedCountSummaryProjection
	if !countSummaryHexDigest(p.ID) {
		return out, ErrEvidence
	}
	if !p.Planned || !b.Complete || b.Plan != p.ID || p.Admission != s.ID || s.Expected <= 0 || s.Captured != s.Expected || b.Cuts != p.PlannedCuts || b.Sources != p.PlannedSources || b.Sources != s.Expected || p.Input.SourceRoot != s.SourceRoot || (s.State != "executing" && s.State != "published") {
		return out, ErrConflict
	}
	out.ValuesTable, out.FieldsTable = b.Outputs[0].Table.Table, b.Outputs[1].Table.Table
	if out.ValuesTable != "tav_"+p.ID[:52] || out.FieldsTable != "taf_"+p.ID[:52] {
		return out, ErrEvidence
	}
	for _, o := range b.Outputs {
		if o.Table.Catalog != s.Catalog || o.Table.Schema != s.Schema || o.Commit.SnapshotID <= 0 || o.Marker == "" {
			return out, ErrEvidence
		}
	}
	out.Projection = fieldvalue.CountSummaryProjection{Tenant: s.Tenant, Namespace: p.Input.Namespace, Generation: "trino_" + p.ID,
		Values:    fieldvalue.SourceCut{TableUUID: b.Outputs[0].Commit.TableUUID, Snapshot: fmtSnapshot(b.Outputs[0].Commit.SnapshotID)},
		Fields:    fieldvalue.SourceCut{TableUUID: b.Outputs[1].Commit.TableUUID, Snapshot: fmtSnapshot(b.Outputs[1].Commit.SnapshotID)},
		SourceSet: &fieldvalue.CountSummarySourceSet{Version: fieldvalue.CountSummaryScopeSourceSetVersion, ID: p.ID, Count: s.Expected, Root: s.SourceRoot}, SourceProof: s.SourceRoot,
		ValueRows: b.Outputs[0].Rows, FieldRows: b.Outputs[1].Rows, Layout: fieldvalue.CountSummaryVersion, Extraction: fieldvalue.ExtractionVersion, Normalization: fieldvalue.NormalizationVersion, DigestKeyID: s.DigestKey}
	if !out.Projection.Complete() {
		return out, ErrEvidence
	}
	return out, nil
}

// ReleaseNextTrinoSummarySourceHolds is the bounded host entry point. The durable
// published/cleaned index, not an in-memory list or caller-supplied generation
// inventory, identifies pending cleanup after restart. Concurrent workers may
// select the same header; its transaction serializes cursor advancement.
func (a *Admission) ReleaseNextTrinoSummarySourceHolds(ctx context.Context, limit int) (TrinoSummaryAdmission, bool, error) {
	if a == nil || a.control == nil || limit < 1 || limit > trinoAdmissionPageRows {
		return TrinoSummaryAdmission{}, false, ErrEvidence
	}
	var plan string
	err := a.control.QueryRowContext(ctx, `SELECT p.id FROM lake_admission.trino_summary_admissions a
 JOIN lake_admission.trino_summary_plans p ON p.namespace=a.namespace AND p.admission=a.id
 WHERE a.namespace=$1 AND a.state='published' AND a.cleaned<a.captured ORDER BY a.id LIMIT 1`, a.namespace).Scan(&plan)
	if errors.Is(err, sql.ErrNoRows) {
		return TrinoSummaryAdmission{}, false, nil
	}
	if err != nil {
		return TrinoSummaryAdmission{}, false, err
	}
	s, err := a.ReleaseTrinoSummarySourceHolds(ctx, plan, limit)
	return s, err == nil, err
}

// PublishTrinoSummaryAssembly exposes one complete two-table generation. Catalog
// IO runs outside the short transaction. The durable receipt and cleanup authority
// commit atomically with the shared descriptor. Replays return the original
// receipt without overwriting a later generation or requiring old sources current.
func (a *Admission) PublishTrinoSummaryAssembly(ctx context.Context, plan string, recover trino.SummaryRecovery) (out PublishedCountSummaryProjection, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(plan) {
		return out, ErrEvidence
	}
	if out, err = a.trinoSummaryPublication(ctx, a.control, plan); err == nil {
		return out, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return out, err
	}
	if recover == nil {
		return out, ErrEvidence
	}
	p, err := a.TrinoSummaryPlan(ctx, plan)
	if err != nil {
		return out, err
	}
	s, err := a.TrinoSummaryAdmission(ctx, p.Admission)
	if err != nil {
		return out, err
	}
	b, err := a.TrinoSummaryAssembly(ctx, plan)
	if err != nil {
		return out, err
	}
	out, err = trinoAssemblyProjection(p, s, b)
	if err != nil {
		return out, err
	}
	for _, o := range b.Outputs {
		proof, e := recover(ctx, o.Table, o.Marker)
		if e != nil {
			return PublishedCountSummaryProjection{}, e
		}
		if proof.CatalogCommit == nil || *proof.CatalogCommit != o.Commit || proof.UpdateCount == nil || *proof.UpdateCount != o.Rows {
			return PublishedCountSummaryProjection{}, ErrEvidence
		}
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if err = a.lockCountSummaryLifecycle(ctx, tx, out.ValuesTable, out.FieldsTable, false); err != nil {
		return out, err
	}
	s, err = a.trinoSummaryAdmission(ctx, tx, p.Admission, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	// A concurrent identical publication may already have finished. Do not
	// overwrite a subsequent generation when retrying a lost acknowledgment.
	if prior, e := a.trinoSummaryPublication(ctx, tx, plan); e == nil {
		return prior, tx.Commit()
	} else if !errors.Is(e, sql.ErrNoRows) {
		return out, e
	}
	if s.State != "executing" || s.Cleaned != 0 {
		return out, ErrConflict
	}
	current, err := a.trinoSummaryAssembly(ctx, tx, plan, "FOR SHARE")
	if err != nil {
		return out, err
	}
	if current != b {
		return out, ErrConflict
	}
	wire, _ := json.Marshal(out)
	if len(wire) > 65536 {
		return out, ErrQueryBudget
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO lake_admission.trino_summary_publications(namespace,plan,definition,checksum) VALUES($1,$2,$3,$4)`, a.namespace, plan, wire, hashString(string(wire))); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET state='published' WHERE namespace=$1 AND id=$2`, a.namespace, s.ID); err != nil {
		return out, err
	}
	// Shared publication checks the frozen epoch under FOR SHARE, preventing a
	// source publication between validation and COMMIT, never during engine IO.
	if err = a.publishCountSummaryProjection(ctx, tx, out.ValuesTable, out.FieldsTable, out.Projection); err != nil {
		return PublishedCountSummaryProjection{}, err
	}
	return out, tx.Commit()
}

func (a *Admission) checkTrinoCountSourceSet(ctx context.Context, q countSourceRowQuery, p fieldvalue.CountSummaryProjection, current bool, lock string) error {
	if p.SourceSet == nil || p.SourceSet.Version != fieldvalue.CountSummaryScopeSourceSetVersion || !p.Complete() {
		return ErrEvidence
	}
	stored, err := a.trinoSummaryPublication(ctx, q, p.SourceSet.ID)
	if err != nil {
		return err
	}
	want, _ := json.Marshal(stored.Projection)
	got, _ := json.Marshal(p)
	if string(got) != string(want) {
		return ErrEvidence
	}
	plan, err := a.trinoSummaryPlan(ctx, q, p.SourceSet.ID, "")
	if err != nil {
		return err
	}
	s, err := a.trinoSummaryAdmission(ctx, q, plan.Admission, "")
	if err != nil {
		return err
	}
	if s.State != "published" || s.Tenant != p.Tenant || s.Captured != s.Expected || s.Expected != p.SourceSet.Count || s.SourceRoot != p.SourceProof || s.DigestKey != p.DigestKeyID {
		return ErrEvidence
	}
	if current {
		epoch, e := a.countSourceEpoch(ctx, q, p.Tenant, lock)
		if e != nil {
			return e
		}
		if epoch != s.SourceEpoch {
			return fieldvalue.ErrIncompleteCoverage
		}
	}
	return nil
}

func (a *Admission) trinoCountSourceEntry(ctx context.Context, plan, collection string) (fieldvalue.CountSummarySource, error) {
	var zero fieldvalue.CountSummarySource
	p, err := a.TrinoSummaryPlan(ctx, plan)
	if err != nil {
		return zero, err
	}
	var wire []byte
	var checksum string
	err = a.control.QueryRowContext(ctx, `SELECT definition,checksum FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND collection_hash=$3`, a.namespace, p.Admission, hashString(collection)).Scan(&wire, &checksum)
	if errors.Is(err, sql.ErrNoRows) {
		return zero, fieldvalue.ErrIncompleteCoverage
	}
	if err != nil {
		return zero, err
	}
	e, err := decodeTrinoAdmissionEntry(wire, checksum)
	if err != nil {
		return zero, err
	}
	if e.Source.Coverage.Collection != collection {
		return zero, ErrEvidence
	}
	return e.Source, nil
}

// ReleaseTrinoSummarySourceHolds drains only successfully published work, at
// most 128 holds per transaction. Source metadata stays immutable for pinned
// readers; this is NOT admission abandonment or output/table retirement.
func (a *Admission) ReleaseTrinoSummarySourceHolds(ctx context.Context, plan string, limit int) (out TrinoSummaryAdmission, err error) {
	if a == nil || a.control == nil || !countSummaryHexDigest(plan) || limit < 1 || limit > trinoAdmissionPageRows {
		return out, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	p, err := a.trinoSummaryPlan(ctx, tx, plan, "")
	if err != nil {
		return out, err
	}
	out, err = a.trinoSummaryAdmission(ctx, tx, p.Admission, "FOR UPDATE")
	if err != nil {
		return out, err
	}
	if out.State != "published" {
		return out, ErrConflict
	}
	if _, err = a.trinoSummaryPublication(ctx, tx, plan); err != nil {
		return out, err
	}
	out, err = a.releaseTrinoSummaryHolds(ctx, tx, out, limit)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// Callers must establish published or quiesced-retirement authority under the
// admission lock before draining holds. Definitions remain immutable.
func (a *Admission) releaseTrinoSummaryHolds(ctx context.Context, tx *sql.Tx, out TrinoSummaryAdmission, limit int) (TrinoSummaryAdmission, error) {
	end := min(out.Captured, out.Cleaned+int64(limit))
	var err error
	for ordinal := out.Cleaned + 1; ordinal <= end; ordinal++ {
		var token, execution string
		if err = tx.QueryRowContext(ctx, `SELECT pin_token,pin_execution FROM lake_admission.trino_summary_admission_entries WHERE namespace=$1 AND admission=$2 AND ordinal=$3 FOR UPDATE`, a.namespace, out.ID, ordinal).Scan(&token, &execution); err != nil {
			return out, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admission_entries SET pin_token=NULL,pin_execution=NULL WHERE namespace=$1 AND admission=$2 AND ordinal=$3`, a.namespace, out.ID, ordinal); err != nil {
			return out, err
		}
		if _, err = tx.ExecContext(ctx, `DELETE FROM lake_admission.field_value_uses WHERE namespace=$1 AND token=$2 AND execution=$3`, a.namespace, token, execution); err != nil {
			return out, err
		}
		out.Cleaned = ordinal
	}
	if _, err = tx.ExecContext(ctx, `UPDATE lake_admission.trino_summary_admissions SET cleaned=$3 WHERE namespace=$1 AND id=$2`, a.namespace, out.ID, out.Cleaned); err != nil {
		return out, err
	}
	return out, nil
}
