package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"sort"

	"jsonstorage/internal/fieldvalue"
)

// Changed records alone cannot authorize a newly eligible field.
func queryFieldsNeedBackfill(catalog *fieldvalue.Catalog, previous []byte, prior fieldvalue.SourceCut) (bool, error) {
	if catalog != nil && len(catalog.Fields) == 0 {
		return false, nil
	}
	var old queryFieldCoverage
	if len(previous) != 0 && json.Unmarshal(previous, &old) != nil {
		return false, ErrEvidence
	}
	if old.Version != queryFieldCoverageVersion || !prior.Valid() || old.Source != prior {
		return true, nil
	}
	if old.All {
		return false, nil
	}
	if catalog == nil {
		return true, nil
	}
	for _, field := range catalog.Fields {
		if !old.Fields[field.ID] {
			return true, nil
		}
	}
	return false, nil
}

// Only pure additions over a proven selective generation can keep the old
// rows. A removed field, unknown descriptor or changed storage policy keeps the
// compatibility rebuild when an expansion would otherwise publish mixed rows.
func addedQueryFields(catalog *fieldvalue.Catalog, previous []byte, prior fieldvalue.SourceCut) []string {
	var old queryFieldCoverage
	if catalog == nil || !prior.Valid() || json.Unmarshal(previous, &old) != nil ||
		old.Version != queryFieldCoverageVersion || old.Source != prior || old.All {
		return nil
	}
	var added []string
	covered := 0
	for _, spec := range catalog.Fields {
		if old.Fields[spec.ID] {
			covered++
		} else {
			added = append(added, spec.ID)
		}
	}
	if covered != len(old.Fields) {
		return nil
	}
	sort.Strings(added)
	return added
}

func fieldValueDeltaCatalog(catalog *fieldvalue.Catalog, added []string) *fieldvalue.Catalog {
	if len(added) == 0 {
		return catalog
	}
	prior := *catalog
	prior.Fields = make(map[string]fieldvalue.FieldSpec, len(catalog.Fields)-len(added))
	for path, field := range catalog.Fields {
		if _, found := slices.BinarySearch(added, field.ID); !found {
			prior.Fields[path] = field
		}
	}
	return &prior
}

func (w *FieldValueWorker) ensureQueryFieldCoverage(ctx context.Context, work fieldValueWork, job fieldValueJob, catalog *fieldvalue.Catalog) (bool, error) {
	if work.Backfill {
		return false, nil
	}
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	stored, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err != nil || stored == nil || !sameFieldValueJob(*stored, job) {
		return false, errors.Join(ErrConflict, err)
	}
	var previous []byte
	var prior fieldvalue.SourceCut
	var matchingPolicy bool
	err = tx.QueryRowContext(ctx, `SELECT query_field_coverage,COALESCE(source_table_uuid,''),COALESCE(source_snapshot,''),COALESCE(schema_snapshot_id,0),
COALESCE(coverage_status='complete' AND indexed_records=expected_records AND extraction_version=$3 AND normalization_version=$4 AND digest_key_id=$5,false)
FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, w.admission.namespace, work.Scope,
		fieldvalue.ExtractionVersion, fieldvalue.NormalizationVersion, w.extractor.DigestKeyID).Scan(&previous, &prior.TableUUID, &prior.Snapshot, &prior.SchemaSnapshotID, &matchingPolicy)
	if err != nil {
		return false, err
	}
	needed, err := queryFieldsNeedBackfill(catalog, previous, prior)
	// An older descriptor may contain only the first page of its generation.
	// It cannot resume under the new completeness contract, even when its field
	// set is unchanged (or empty). The existing bounded rebuild recovers it.
	if err != nil {
		return false, err
	}
	if len(job.AddedFields) > 0 {
		if !needed || !matchingPolicy || prior.TableUUID != job.Snapshot.TableUUID ||
			!slices.Equal(job.AddedFields, addedQueryFields(catalog, previous, prior)) {
			return false, ErrEvidence
		}
		return false, nil
	}
	if !needed && job.PagedChanges {
		return false, nil
	}
	if err = w.admission.checkFieldValuePin(ctx, tx, work, stored); err != nil {
		return false, err
	}
	if _, supported := w.writer.(fieldValueExpansionWriter); supported && matchingPolicy && job.PagedChanges &&
		prior.TableUUID == job.Snapshot.TableUUID && job.Snapshot.SnapshotID > 0 {
		next := job
		next.AddedFields = addedQueryFields(catalog, previous, prior)
		if len(next.AddedFields) > 0 {
			// A capture can run between the native commit and receipt completion.
			// Require the frozen change generation to account for the captured
			// population before choosing to reuse existing field rows.
			var requested int64
			var writing bool
			if err = tx.QueryRowContext(ctx, `SELECT w.requested,c.active_batch IS NOT NULL
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND w.scope=$2`, w.admission.namespace, work.Scope).Scan(&requested, &writing); err != nil {
				return false, err
			}
			if requested != job.Generation {
				if err = tx.Rollback(); err != nil {
					return false, err
				}
				return true, w.admission.abandonFieldValueJob(ctx, work, w.enrollment)
			}
			if writing {
				return false, ErrBackpressure
			}
			if err = w.writeFieldValueProgress(ctx, tx, work, next, true); err == nil {
				return true, tx.Commit()
			}
			// Wide coverage still progresses through the existing rebuild
			// when the added IDs do not fit the compact job descriptor.
			if !errors.Is(err, ErrQueryBudget) {
				return false, err
			}
		}
	}
	if err = w.requireFieldValueRebuild(ctx, tx, work, stored); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (w *FieldValueWorker) requireFieldValueRebuild(ctx context.Context, tx *sql.Tx, work fieldValueWork, stored *fieldValueJob) error {
	if err := releaseFieldValueEnrollment(ctx, tx, stored.Pin, w.enrollment); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lake_admission.query_pins SET until_at='-infinity' WHERE namespace=$1 AND scope=$2 AND token=$3`, w.admission.namespace, work.Scope, stored.Pin); err != nil {
		return err
	}
	// Retain the previous published cut and newer coalesced changes. Only this
	// attempt's job is retired; ordinary claim/rebuild/publication owns the rest.
	result, err := tx.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET backfill_required=true,
job_generation=NULL,job_pin=NULL,job=NULL,job_checksum=NULL,
lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND scope=$2 AND attempt=$3 AND job_generation=$4`, w.admission.namespace, work.Scope, work.Attempt, stored.Generation)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrConflict, err)
	}
	return w.admission.pruneQueryPins(ctx, tx, work.Scope)
}

func (w *FieldValueWorker) restartFieldValueRebuild(ctx context.Context, work fieldValueWork, job fieldValueJob) error {
	tx, err := w.admission.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stored, _, err := w.admission.lockFieldValueJob(ctx, tx, work)
	if err != nil || stored == nil || !sameFieldValueJob(*stored, job) {
		return errors.Join(ErrConflict, err)
	}
	if err = w.admission.checkFieldValuePin(ctx, tx, work, stored); err != nil {
		return err
	}
	if err = w.requireFieldValueRebuild(ctx, tx, work, stored); err != nil {
		return err
	}
	return tx.Commit()
}

const queryFieldCoverageVersion = "query-fields-v2"

// This is field metadata, not record membership. A complete record population
// alone does not prove that a selectively enrolled field was extracted.
type queryFieldCoverage struct {
	Version string               `json:"version"`
	All     bool                 `json:"all"`
	Fields  map[string]bool      `json:"fields"`
	Source  fieldvalue.SourceCut `json:"source"`
}

func publishedQueryFields(catalog *fieldvalue.Catalog, backfill bool, previous []byte, prior, source fieldvalue.SourceCut) ([]byte, error) {
	if !source.Valid() {
		return nil, ErrEvidence
	}
	next := queryFieldCoverage{Version: queryFieldCoverageVersion, All: catalog == nil, Fields: map[string]bool{}, Source: source}
	if catalog != nil {
		for _, f := range catalog.Fields {
			next.Fields[f.ID] = true
		}
	}
	if !backfill {
		var old queryFieldCoverage
		// Legacy/unknown coverage remains unqualified until a full rebuild.
		if len(previous) != 0 {
			if err := json.Unmarshal(previous, &old); err != nil {
				return nil, ErrEvidence
			}
		}
		if old.Version != queryFieldCoverageVersion || old.Source != prior {
			old = queryFieldCoverage{}
		}
		if next.All && !old.All {
			next.Fields = old.Fields
		}
		if !next.All && !old.All {
			for id := range next.Fields {
				if !old.Fields[id] {
					delete(next.Fields, id)
				}
			}
		}
		next.All = next.All && old.All
	}
	return json.Marshal(next)
}
