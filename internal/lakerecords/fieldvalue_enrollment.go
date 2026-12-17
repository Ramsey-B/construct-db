package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

// Creation/retirement share the admission transaction; loading uses the already
// protected source. This port is independent of the lake execution engine.
type fieldValueEnrollmentBinding interface {
	BindFieldValueEnrollment(context.Context, *sql.Tx, string, jsonprofile.Source) error
	LoadBoundFieldValueEnrollment(context.Context, string, jsonprofile.Source, schemacatalog.Snapshot) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error)
	ReleaseFieldValueEnrollment(context.Context, *sql.Tx, string) error
	PruneFieldValueEnrollments(context.Context) error
}

type fieldValueSchemaSnapshot struct{ *schemaSnapshot }

func (*fieldValueSchemaSnapshot) Close() error { return nil } // source pin belongs to the derived job

func (w *FieldValueWorker) loadEnrollment(ctx context.Context, work fieldValueWork, job fieldValueJob, cut QueryCut) (jsonprofile.Summary, []jsonprofile.DiscoverySignature, error) {
	expected := schemaSnapshotIdentity(work.Collection, job.Snapshot)
	binder, ok := w.enrollment.(fieldValueEnrollmentBinding)
	if !ok {
		return w.enrollment.LoadFieldValueEnrollment(ctx, expected)
	}
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	defer tx.Rollback()
	stored, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err == nil && (stored == nil || !sameFieldValueJob(*stored, job)) {
		err = ErrConflict
	}
	if err == nil {
		err = w.admission.checkFieldValuePin(ctx, tx, work, &job)
	}
	if err == nil {
		var wire []byte
		var digest string
		e := tx.QueryRowContext(ctx, `SELECT job,job_checksum FROM lake_admission.schema_work
WHERE namespace=$1 AND scope=$2 AND requested>completed AND job IS NOT NULL
AND (lease_until>clock_timestamp() OR ready_at BETWEEN clock_timestamp()-interval '3 seconds'
AND clock_timestamp()+interval '250 milliseconds')`, w.admission.namespace, work.Scope).Scan(&wire, &digest)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return jsonprofile.Summary{}, nil, e
		}
		// One profiler is enough when an active public job serves exactly
		// this cut. The normal epoch notification wakes the derived worker.
		// Older cuts and dormant jobs still use private pinned recovery.
		var public refreshJob
		if e == nil && len(wire) <= 16384 && hashString(string(wire)) == digest &&
			json.Unmarshal(wire, &public) == nil && public.Source == expected {
			return jsonprofile.Summary{}, nil, schemacatalog.ErrNotReady
		}
	}
	if err == nil {
		err = binder.BindFieldValueEnrollment(ctx, tx, job.Pin, expected)
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		return jsonprofile.Summary{}, nil, err
	}
	return binder.LoadBoundFieldValueEnrollment(ctx, job.Pin, expected, &fieldValueSchemaSnapshot{w.inventorySnapshot(cut, work.Collection)})
}

func releaseFieldValueEnrollment(ctx context.Context, tx *sql.Tx, pin string, ports ...fieldValueEnrollmentReader) error {
	for _, port := range ports {
		if binder, ok := port.(fieldValueEnrollmentBinding); ok {
			if err := binder.ReleaseFieldValueEnrollment(ctx, tx, pin); err != nil {
				return err
			}
		}
	}
	return nil
}

// Keep the selection used by an in-flight job for every page. An older
// checkpoint must never claim coverage for rows its previous pages omitted.
// A subsequent job reconciles additions through ensureQueryFieldCoverage.
func (job fieldValueJob) enrollmentSignatures(src []jsonprofile.DiscoverySignature) []jsonprofile.DiscoverySignature {
	if job.IncludeSmallIntegers {
		return src
	}
	selected := make([]jsonprofile.DiscoverySignature, 0, len(src))
	for _, s := range src {
		if s.Kind == "integer" && s.ProbeEligible() && !s.GlobalEligible() {
			continue
		}
		selected = append(selected, s)
	}
	return selected
}
