package lakerecords

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// CountSummaryProjectionWorker coalesces complete occurrence publications into
// one tenant generation. It is deliberately independent of ingestion: current
// raw/occurrence reads continue while a protected immutable source vector is
// reduced and only the final descriptor switch creates query authority.
type CountSummaryProjectionWorker struct {
	admission    *Admission
	reader       *FieldValueLakeReader
	lake         *CountSummaryProjectionLake
	membership   *MembershipProjectionLake
	rangeCleanup versionedCleanupExecutor
	tempRoot     string
	options      MembershipProjectionBuildOptions
}

func NewCountSummaryProjectionWorker(a *Admission, reader *FieldValueLakeReader, lake *CountSummaryProjectionLake,
	tempRoot string, options MembershipProjectionBuildOptions) (*CountSummaryProjectionWorker, error) {
	if a == nil || reader == nil || lake == nil || reader.admission != a || lake.admission != a || tempRoot == "" || !filepath.IsAbs(tempRoot) {
		return nil, ErrEvidence
	}
	options.TempDir = filepath.Join(tempRoot, "validate")
	var err error
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return nil, err
	}
	return &CountSummaryProjectionWorker{admission: a, reader: reader, lake: lake,
		tempRoot: filepath.Clean(tempRoot), options: options}, nil
}

func (a *Admission) claimCountSummaryProjectionWork(ctx context.Context) (membershipProjectionWork, bool, error) {
	return a.claimCountSummaryProjectionWorkFor(ctx, false)
}

func (a *Admission) claimCountSummaryProjectionWorkFor(ctx context.Context, trino bool) (membershipProjectionWork, bool, error) {
	return a.claimCountSummaryProjectionWorkLease(ctx, trino, 5*time.Minute, 0)
}

// The local reducer scans a whole protected occurrence cut. An active
// replacement invalidates that work on its next field-value publication.
// Give the replacement the writer's resources while it builds. This predicate
// only gates background execution; prior exact coverage remains readable.
const countSummaryFieldBackfillPending = `EXISTS (
 SELECT 1 FROM lake_admission.collections collection
 JOIN lake_admission.field_value_work fields USING(namespace,scope)
 WHERE collection.namespace=w.namespace AND collection.tenant=w.tenant
 AND fields.backfill_required AND fields.job_generation IS NOT NULL
 AND fields.requested>fields.completed
)`

// A range publisher rewrites one vector for the tenant. Starting after
// the first of several field publications races the rest and can commit
// obsolete files on all three tables. Give pending field work a bounded
// head start. A quiet tenant or a durable replay never waits for this window.
const rangeCoalesceWindow = 4 * time.Second

// ready_at marks the first notification after idle. Subsequent updates may
// wake a retry early but cannot move an already pending deadline later.
const requestCountSummary = `INSERT INTO lake_admission.count_summary_projection_work AS w(namespace,tenant)
VALUES($1,$2) ON CONFLICT(namespace,tenant) DO UPDATE SET
requested=w.requested+1,
ready_at=CASE WHEN w.requested=w.completed THEN EXCLUDED.ready_at
              ELSE LEAST(w.ready_at,EXCLUDED.ready_at) END`

func (a *Admission) claimCountSummaryProjectionWorkLease(ctx context.Context, trino bool, lease, window time.Duration) (membershipProjectionWork, bool, error) {
	var work membershipProjectionWork
	if lease < time.Second || lease > 10*time.Minute {
		return work, false, ErrEvidence
	}
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		return work, false, err
	}
	defer tx.Rollback()
	// Serialize profile activation with claims, not with execution or ingestion.
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, "count-publisher/"+a.namespace); err != nil {
		return work, false, err
	}
	var enabled bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.trino_summary_queue_profiles WHERE namespace=$1)`, a.namespace).Scan(&enabled); err != nil {
		return work, false, err
	}
	if enabled != trino {
		return work, false, ErrConflict
	}
	err = tx.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT tenant FROM lake_admission.count_summary_projection_work w
 WHERE namespace=$1 AND requested>completed AND ready_at<=statement_timestamp() AND lease_until<=statement_timestamp()
 AND ($3 OR NOT `+countSummaryFieldBackfillPending+`)
 AND (w.ready_at <= statement_timestamp() - $4 * interval '1 millisecond'
      OR EXISTS (SELECT 1 FROM lake_admission.digest_range_operations o
                 WHERE o.namespace=w.namespace AND o.tenant=w.tenant)
      OR NOT EXISTS (
          SELECT 1 FROM lake_admission.field_value_work f
          JOIN lake_admission.collections c USING(namespace,scope)
          WHERE f.namespace=w.namespace AND c.tenant=w.tenant AND f.requested>f.completed))
 ORDER BY ready_at,tenant LIMIT 1 FOR UPDATE OF w SKIP LOCKED
), claimed AS (
 UPDATE lake_admission.count_summary_projection_work w SET attempt=w.attempt+1,
 lease_until=clock_timestamp()+$2*interval '1 millisecond'
 FROM candidate c WHERE w.namespace=$1 AND w.tenant=c.tenant AND w.requested>w.completed
 AND w.ready_at<=statement_timestamp() AND w.lease_until<=statement_timestamp()
 RETURNING w.tenant,w.requested,w.attempt)
SELECT tenant,requested,attempt FROM claimed`, a.namespace, lease.Milliseconds(), trino, window.Milliseconds()).Scan(&work.Tenant, &work.Requested, &work.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return membershipProjectionWork{}, false, nil
	}
	if err != nil || work.Tenant == "" || work.Requested < 1 || work.Attempt < 1 {
		return membershipProjectionWork{}, false, errors.Join(err, ErrEvidence)
	}
	return work, true, tx.Commit()
}

func (a *Admission) renewCountSummaryProjectionWork(ctx context.Context, work membershipProjectionWork) error {
	if work.Tenant == "" || work.Attempt < 1 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work w
SET lease_until=clock_timestamp()+interval '5 minutes'
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()
AND NOT `+countSummaryFieldBackfillPending, a.namespace, work.Tenant, work.Attempt)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

func (a *Admission) releaseCountSummaryProjectionWork(ctx context.Context, work membershipProjectionWork, delay time.Duration) error {
	if work.Tenant == "" || work.Attempt < 1 || delay < 0 || delay > time.Hour {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work
SET lease_until='-infinity',ready_at=clock_timestamp()+$4::interval
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()`,
		a.namespace, work.Tenant, work.Attempt, delay.String())
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

func (a *Admission) finishCountSummaryProjectionWork(ctx context.Context, work membershipProjectionWork) error {
	if work.Tenant == "" || work.Requested < 1 || work.Attempt < 1 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.count_summary_projection_work
SET completed=GREATEST(completed,$4),lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp() AND requested>completed`,
		a.namespace, work.Tenant, work.Attempt, work.Requested)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

func (r *FieldValueLakeReader) occurrenceCoverageGroups(ctx context.Context, tenant string) ([]postingCoverageGroup, error) {
	rows, err := r.admission.control.QueryContext(ctx, `SELECT c.collection,w.source_table_uuid,w.source_snapshot,COALESCE(w.schema_snapshot_id,0),
w.expected_records,w.indexed_records,w.extraction_version,w.normalization_version,w.digest_key_id,
w.derived_table_name,w.derived_table_uuid,w.derived_snapshot,COALESCE(w.derived_content_revision,'')
FROM lake_admission.field_value_work w JOIN lake_admission.collections c USING(namespace,scope)
WHERE w.namespace=$1 AND c.tenant=$2 AND w.coverage_status='complete'
AND w.derived_table_name IS NOT NULL AND w.derived_table_uuid IS NOT NULL AND w.derived_snapshot IS NOT NULL
ORDER BY w.derived_table_name,w.derived_snapshot,c.collection`, r.admission.namespace, tenant)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	groups := map[string]*postingCoverageGroup{}
	var order []string
	for rows.Next() {
		var collection, sourceUUID, sourceSnapshot, extraction, normalization, digestKey, table, uuid, snapshot, contentRevision string
		var expected, indexed, schemaSnapshot int64
		if err = rows.Scan(&collection, &sourceUUID, &sourceSnapshot, &schemaSnapshot, &expected, &indexed, &extraction,
			&normalization, &digestKey, &table, &uuid, &snapshot, &contentRevision); err != nil {
			return nil, err
		}
		scope := fieldvalue.Scope{Tenant: tenant, Namespace: r.admission.namespace, Collection: collection}
		coverage := fieldvalue.Coverage{Scope: scope, Source: fieldvalue.SourceCut{TableUUID: sourceUUID, Snapshot: sourceSnapshot, SchemaSnapshotID: schemaSnapshot},
			Status: "complete", ExpectedRecords: expected, IndexedRecords: indexed, Extraction: extraction,
			Normalization: normalization, DigestKeyID: digestKey}
		if !coverage.Complete() || digestKey != r.extractor.DigestKeyID || !identifier.MatchString(table) || uuid == "" || snapshot == "" {
			return nil, ErrEvidence
		}
		key := table + "\x00" + uuid + "\x00" + snapshot
		group := groups[key]
		if group == nil {
			group = &postingCoverageGroup{table: table, uuid: uuid, snapshot: snapshot, representative: scope, coverages: map[string]fieldvalue.Coverage{}, contentRevisions: map[string]string{}}
			groups[key], order = group, append(order, key)
		}
		if _, duplicate := group.coverages[collection]; duplicate {
			return nil, ErrEvidence
		}
		group.coverages[collection] = coverage
		group.contentRevisions[collection] = contentRevision
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	out := make([]postingCoverageGroup, 0, len(order))
	for _, key := range order {
		out = append(out, *groups[key])
	}
	return out, nil
}

func countSummarySourcesFromGroups(groups []postingCoverageGroup) ([]fieldvalue.CountSummarySource, error) {
	var sources []fieldvalue.CountSummarySource
	for _, group := range groups {
		if !identifier.MatchString(group.table) || group.uuid == "" || group.snapshot == "" || len(group.coverages) == 0 {
			return nil, ErrEvidence
		}
		for _, coverage := range group.coverages {
			source := fieldvalue.CountSummarySource{Coverage: coverage, ContentRevision: group.contentRevisions[coverage.Collection],
				Occurrences: fieldvalue.SourceCut{TableUUID: group.uuid, Snapshot: group.snapshot}}
			if !source.Valid() {
				return nil, ErrEvidence
			}
			sources = append(sources, source)
		}
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i].Coverage.Collection < sources[j].Coverage.Collection })
	if _, err := fieldvalue.CountSummarySourceProof(sources); err != nil || len(sources) == 0 {
		return nil, errors.Join(err, ErrEvidence)
	}
	return sources, nil
}

func (w *CountSummaryProjectionWorker) build(ctx context.Context, work membershipProjectionWork,
	sources []fieldvalue.CountSummarySource) (resultErr error) {
	groups, err := w.reader.occurrenceCoverageGroups(ctx, work.Tenant)
	if err != nil {
		return err
	}
	groupSources, err := countSummarySourcesFromGroups(groups)
	if err != nil {
		return err
	}
	expectedProof, err := fieldvalue.CountSummarySourceProof(sources)
	if err != nil {
		return err
	}
	actualProof, err := fieldvalue.CountSummarySourceProof(groupSources)
	if err != nil || actualProof != expectedProof {
		return errors.Join(err, ErrConflict)
	}
	sources = groupSources
	var cuts []FieldValueCut
	var inputs []CountSummaryInputCut
	defer func() {
		for i := len(cuts) - 1; i >= 0; i-- {
			resultErr = errors.Join(resultErr, w.admission.ReleaseFieldValueCut(context.Background(), cuts[i]))
		}
	}()
	for _, group := range groups {
		cut, captureErr := w.admission.CaptureFieldValueCut(ctx, group.representative, w.reader.load)
		if captureErr != nil {
			return captureErr
		}
		cuts = append(cuts, cut)
		if cut.Table != group.table || cut.Snapshot.TableUUID != group.uuid || fmtSnapshot(cut.Snapshot.SnapshotID) != group.snapshot {
			return ErrConflict
		}
		collections := make([]string, 0, len(group.coverages))
		for collection := range group.coverages {
			collections = append(collections, collection)
		}
		sort.Strings(collections)
		input := CountSummaryInputCut{Snapshot: cut.Snapshot, Collections: collections}
		if p := w.admission.store.projectionPreparation; p != nil {
			input.spark = p
			input.table = cut.Table
			input.transitions = make(map[string]*countTransition)
			for _, collection := range collections {
				source := fieldvalue.CountSummarySource{Coverage: group.coverages[collection], Occurrences: fieldvalue.SourceCut{TableUUID: group.uuid, Snapshot: group.snapshot}}
				before, t, e := w.admission.countPrevious(ctx, source, group.table, cut.Snapshot)
				if e != nil {
					return e
				}
				if t != nil {
					cuts = append(cuts, before)
					input.transitions[collection] = t
				}
			}
		}
		inputs = append(inputs, input)
	}
	if w.membership != nil {
		return w.reader.usePostingCuts(ctx, cuts, 0, func(useCtx context.Context) error { return w.publishRanges(useCtx, work, sources, inputs) })
	}
	root := filepath.Join(w.tempRoot, "source-"+expectedProof)
	if err = os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	if err = bindMembershipCheckpoint(root, expectedProof); err != nil {
		return err
	}
	planDir := filepath.Join(root, "plan")
	err = w.reader.usePostingCuts(ctx, cuts, 0, func(useCtx context.Context) error {
		if _, statErr := os.Stat(filepath.Join(planDir, "manifest.json")); statErr == nil {
			plan, _, loadErr := LoadCountSummaryPlan(useCtx, planDir)
			if loadErr != nil || plan.SourceProof != expectedProof {
				return errors.Join(loadErr, ErrConflict)
			}
			return nil
		} else if !os.IsNotExist(statErr) {
			return statErr
		}
		options := w.options
		options.TempDir = filepath.Join(root, "spill")
		// Partial checkpoints bind physical inputs; completed plans retain their
		// original receipt and can be reused for proven identical logical content.
		physicalWire, _ := json.Marshal(sources)
		options.CheckpointDir = filepath.Join(root, "collections", hashString(string(physicalWire)))
		_, buildErr := BuildCountSummaryPlanFromSnapshots(useCtx, w.reader.open, inputs, planDir, sources, options)
		return withBackgroundStage("count_summary_plan_build", buildErr)
	})
	if err != nil {
		return err
	}
	err = timeCountSummaryPhase(ctx, "count_summary_publish", func() error {
		_, publishErr := w.lake.PublishPlan(ctx, planDir)
		return publishErr
	})
	if err == nil {
		_ = os.RemoveAll(root)
	}
	return err
}

func (w *CountSummaryProjectionWorker) withLease(ctx context.Context, work membershipProjectionWork, build func(context.Context) error) error {
	buildCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		ticker := time.NewTicker(membershipProjectionRenewInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-buildCtx.Done():
				done <- nil
				return
			case <-ticker.C:
				if err := w.admission.renewCountSummaryProjectionWork(buildCtx, work); err != nil {
					cancel()
					done <- err
					return
				}
			}
		}
	}()
	err := build(buildCtx)
	close(stop)
	return errors.Join(err, <-done)
}

func (w *CountSummaryProjectionWorker) Step(ctx context.Context) (bool, error) {
	var work membershipProjectionWork
	var found bool
	var err error
	if w.membership != nil {
		work, found, err = w.admission.claimCountSummaryProjectionWorkLease(ctx, false, 5*time.Minute, rangeCoalesceWindow)
	} else {
		work, found, err = w.admission.claimCountSummaryProjectionWork(ctx)
	}
	if err != nil || !found {
		return false, err
	}
	retry := func(cause error) (bool, error) {
		delay := time.Second
		if errors.Is(cause, ErrConflict) || errors.Is(cause, ErrBackpressure) {
			delay = 10 * time.Millisecond
		}
		_ = w.admission.releaseCountSummaryProjectionWork(context.Background(), work, delay)
		return true, cause
	}
	if w.membership != nil {
		if err = w.resumeRangeOperation(ctx, work); err != nil {
			return retry(err)
		}
	}
	sources, err := w.admission.CountSummaryProjectionSources(ctx, work.Tenant)
	if err != nil {
		return retry(err)
	}
	if w.membership == nil {
		if published, publishedErr := w.admission.CountSummaryProjection(ctx, work.Tenant); publishedErr == nil {
			if !published.Projection.Covers(sources) {
				return retry(ErrConflict)
			}
			return true, w.admission.finishCountSummaryProjectionWork(ctx, work)
		} else if !errors.Is(publishedErr, sql.ErrNoRows) && !errors.Is(publishedErr, fieldvalue.ErrIncompleteCoverage) {
			return retry(publishedErr)
		}
	}
	if err = os.MkdirAll(w.tempRoot, 0o700); err != nil {
		return retry(err)
	}
	if err = w.withLease(ctx, work, func(buildCtx context.Context) error { return w.build(buildCtx, work, sources) }); err != nil {
		return retry(err)
	}
	return true, w.admission.finishCountSummaryProjectionWork(ctx, work)
}

func (w *CountSummaryProjectionWorker) Run(ctx context.Context, poll, turnTimeout time.Duration, observe func(error)) error {
	if poll < 10*time.Millisecond || poll > time.Minute || turnTimeout < time.Minute || turnTimeout > 6*time.Hour {
		return ErrQueryBudget
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		turn, cancel := context.WithTimeout(ctx, turnTimeout)
		worked, err := w.Step(turn)
		cancel()
		if err != nil && observe != nil {
			observe(err)
		}
		if worked && err == nil {
			continue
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
