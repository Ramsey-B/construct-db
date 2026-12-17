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

const membershipProjectionRenewInterval = time.Minute

type membershipProjectionWork struct {
	Tenant    string
	Requested int64
	Attempt   int64
}

// MembershipProjectionWorker rebuilds the compact digest-to-field navigation
// projection from exact protected posting snapshots. Its PostgreSQL work item is
// coalescing: any source publication during a build leaves requested>completed
// and therefore schedules another generation without interrupting the current
// immutable read.
type MembershipProjectionWorker struct {
	admission *Admission
	reader    *FieldValueLakeReader
	lake      *MembershipProjectionLake
	tempRoot  string
	options   MembershipProjectionBuildOptions
}

func NewMembershipProjectionWorker(a *Admission, reader *FieldValueLakeReader, lake *MembershipProjectionLake,
	tempRoot string, options MembershipProjectionBuildOptions) (*MembershipProjectionWorker, error) {
	if a == nil || reader == nil || lake == nil || reader.admission != a || lake.admission != a ||
		tempRoot == "" || !filepath.IsAbs(tempRoot) {
		return nil, ErrEvidence
	}
	options.TempDir = filepath.Join(tempRoot, "validate")
	var err error
	options, err = normalizeMembershipProjectionOptions(options)
	if err != nil {
		return nil, err
	}
	return &MembershipProjectionWorker{admission: a, reader: reader, lake: lake,
		tempRoot: filepath.Clean(tempRoot), options: options}, nil
}

func (a *Admission) claimMembershipProjectionWork(ctx context.Context) (membershipProjectionWork, bool, error) {
	var work membershipProjectionWork
	err := a.control.QueryRowContext(ctx, `WITH candidate AS MATERIALIZED (
 SELECT tenant FROM lake_admission.membership_projection_work
 WHERE namespace=$1 AND requested>completed AND ready_at<=statement_timestamp()
 AND lease_until<=statement_timestamp()
 ORDER BY ready_at,tenant LIMIT 1 FOR UPDATE SKIP LOCKED
), claimed AS (
 UPDATE lake_admission.membership_projection_work w SET attempt=w.attempt+1,
	lease_until=clock_timestamp()+interval '5 minutes'
 FROM candidate c WHERE w.namespace=$1 AND w.tenant=c.tenant
 AND w.requested>w.completed AND w.ready_at<=statement_timestamp()
 AND w.lease_until<=statement_timestamp()
 RETURNING w.tenant,w.requested,w.attempt
)
SELECT tenant,requested,attempt FROM claimed`, a.namespace).Scan(&work.Tenant, &work.Requested, &work.Attempt)
	if errors.Is(err, sql.ErrNoRows) {
		return membershipProjectionWork{}, false, nil
	}
	if err != nil || work.Tenant == "" || work.Requested < 1 || work.Attempt < 1 {
		return membershipProjectionWork{}, false, errors.Join(err, ErrEvidence)
	}
	return work, true, nil
}

func (a *Admission) renewMembershipProjectionWork(ctx context.Context, work membershipProjectionWork) error {
	if work.Tenant == "" || work.Attempt < 1 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work
SET lease_until=clock_timestamp()+interval '5 minutes'
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()`,
		a.namespace, work.Tenant, work.Attempt)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

func (a *Admission) releaseMembershipProjectionWork(ctx context.Context, work membershipProjectionWork, delay time.Duration) error {
	if work.Tenant == "" || work.Attempt < 1 || delay < 0 || delay > time.Hour {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work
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

func (a *Admission) finishMembershipProjectionWork(ctx context.Context, work membershipProjectionWork) error {
	if work.Tenant == "" || work.Requested < 1 || work.Attempt < 1 {
		return ErrEvidence
	}
	result, err := a.control.ExecContext(ctx, `UPDATE lake_admission.membership_projection_work
SET completed=GREATEST(completed,$4),lease_until='-infinity',ready_at=clock_timestamp()
WHERE namespace=$1 AND tenant=$2 AND attempt=$3 AND lease_until>clock_timestamp()
AND requested>completed`, a.namespace, work.Tenant, work.Attempt, work.Requested)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil || changed != 1 {
		return errors.Join(err, ErrConflict)
	}
	return nil
}

func membershipSourcesFromGroups(groups []postingCoverageGroup) ([]fieldvalue.MembershipSource, error) {
	var sources []fieldvalue.MembershipSource
	for _, group := range groups {
		if !identifier.MatchString(group.table) || group.uuid == "" || group.snapshot == "" || len(group.coverages) == 0 {
			return nil, ErrEvidence
		}
		for _, coverage := range group.coverages {
			source := fieldvalue.MembershipSource{Coverage: coverage, ContentRevision: group.contentRevisions[coverage.Collection],
				Postings: fieldvalue.SourceCut{TableUUID: group.uuid, Snapshot: group.snapshot}}
			if !source.Valid() {
				return nil, ErrEvidence
			}
			sources = append(sources, source)
		}
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i].Coverage.Collection < sources[j].Coverage.Collection })
	if _, err := fieldvalue.MembershipSourceProof(sources); err != nil || len(sources) == 0 {
		return nil, errors.Join(err, ErrEvidence)
	}
	return sources, nil
}

func (w *MembershipProjectionWorker) build(ctx context.Context, work membershipProjectionWork,
	sources []fieldvalue.MembershipSource) (resultErr error) {
	phase, began := "membership_capture", time.Now()
	observe := func(success bool) {
		observeFieldValuePhase(ctx, FieldValuePhaseEvent{Phase: phase, Success: success, Elapsed: time.Since(began)})
	}
	next := func(value string) { observe(true); phase, began = value, time.Now() }
	defer func() { observe(resultErr == nil) }()
	base, pending, err := w.admission.membershipBuild(ctx, work.Tenant)
	if err != nil {
		return err
	}
	if pending != nil {
		base, err = w.lake.resolveMembershipPending(ctx, work, pending)
		if err != nil {
			return err
		}
	}
	if base.Snapshot != 0 {
		projection, e := base.projection(w.admission.namespace, work.Tenant)
		if e != nil {
			return e
		}
		if projection.Covers(sources) {
			return w.admission.PublishMembershipProjection(ctx, base.Table, projection)
		}
	}
	groups, err := w.reader.postingCoverageGroups(ctx, work.Tenant)
	if err != nil {
		return err
	}
	groupSources, err := membershipSourcesFromGroups(groups)
	if err != nil {
		return err
	}
	expectedProof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		return err
	}
	actualProof, err := fieldvalue.MembershipSourceProof(groupSources)
	if err != nil || actualProof != expectedProof {
		return errors.Join(err, ErrConflict)
	}
	sources = groupSources
	old := map[string]membershipFragment{}
	for _, f := range base.Fragments {
		old[f.Source.Coverage.Collection] = f
	}
	table, err := w.lake.Ensure(ctx, work.Tenant)
	if err != nil {
		return err
	}
	before, err := w.lake.load(ctx, table)
	if err != nil {
		return err
	}
	changed := map[string]membershipFragment{}
	next("membership_build")
	for _, source := range sources {
		if prior, ok := old[source.Coverage.Collection]; ok && membershipSameSource(prior.Source, source) {
			continue
		}
		var group *postingCoverageGroup
		for i := range groups {
			if _, ok := groups[i].coverages[source.Coverage.Collection]; ok {
				group = &groups[i]
				break
			}
		}
		if group == nil {
			return ErrEvidence
		}
		fragment, e := w.buildMembershipFragment(ctx, source, *group, before.registrationLocation)
		if e != nil {
			return e
		}
		changed[source.Coverage.Collection] = fragment
	}
	next("membership_publish")
	intent, err := membershipPending(base, table, before, sources, changed)
	if err != nil {
		return err
	}
	if err = w.admission.saveMembershipPending(ctx, work, base, intent); err != nil {
		return err
	}
	state, err := w.lake.resolveMembershipPending(ctx, work, &intent)
	if err != nil {
		return err
	}
	projection, err := state.projection(w.admission.namespace, work.Tenant)
	if err != nil {
		return err
	}
	return w.admission.PublishMembershipProjection(ctx, table, projection)
}

func (w *MembershipProjectionWorker) buildMembershipFragment(ctx context.Context, source fieldvalue.MembershipSource, group postingCoverageGroup, tableRoot string) (fragment membershipFragment, resultErr error) {
	cut, err := w.admission.CaptureFieldValuePostingCut(ctx, group.representative, w.reader.load)
	if err != nil {
		return fragment, err
	}
	defer func() {
		resultErr = errors.Join(resultErr, w.admission.ReleaseFieldValueCut(context.Background(), cut))
	}()
	if cut.Table != group.table || cut.Snapshot.TableUUID != group.uuid || fmtSnapshot(cut.Snapshot.SnapshotID) != group.snapshot {
		return fragment, ErrConflict
	}
	sources := []fieldvalue.MembershipSource{source}
	proof, err := fieldvalue.MembershipSourceProof(sources)
	if err != nil {
		return fragment, err
	}
	root := filepath.Join(w.tempRoot, "source-"+proof)
	if err = os.MkdirAll(root, 0o700); err != nil {
		return fragment, err
	}
	if err = bindMembershipCheckpoint(root, proof); err != nil {
		return fragment, err
	}
	options := w.options
	options.TempDir = filepath.Join(root, "spill")
	wire, _ := json.Marshal(sources)
	options.CheckpointDir = filepath.Join(root, "ranges", hashString(string(wire)))
	planDir := filepath.Join(root, "plan")
	err = w.reader.usePostingCuts(ctx, []FieldValueCut{cut}, 0, func(useCtx context.Context) error {
		reused, e := loadExistingMembershipProjectionPlan(useCtx, planDir, proof)
		if e != nil || reused {
			return e
		}
		_, _, e = BuildMembershipProjectionPlanFromSnapshots(useCtx, w.reader.open, []MembershipProjectionInputCut{{Table: group.table, Snapshot: cut.Snapshot, Collections: []string{source.Coverage.Collection}}}, planDir, sources, "g_"+proof, options)
		return e
	})
	if err != nil {
		return fragment, err
	}
	fragment, err = w.lake.uploadMembershipPlan(ctx, planDir, tableRoot)
	if err == nil {
		_ = os.RemoveAll(root)
	}
	return fragment, err
}

func loadExistingMembershipProjectionPlan(ctx context.Context, planDir, expectedProof string) (bool, error) {
	if _, err := os.Stat(filepath.Join(planDir, "manifest.json")); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	plan, _, err := LoadMembershipProjectionPlan(ctx, planDir)
	// A completed plan is immutable recovery evidence. In particular, a lease
	// cancellation can interrupt byte verification without proving corruption.
	// Never erase that evidence on an ambiguous load failure; a later turn can
	// verify and publish the same bytes. Corrupt plans require explicit operator
	// quarantine or removal rather than silent destructive recovery.
	if err != nil {
		return false, err
	}
	if plan.SourceProof != expectedProof || plan.Generation != "g_"+expectedProof {
		return false, ErrConflict
	}
	return true, nil
}

func bindMembershipCheckpoint(root, sourceProof string) error {
	if len(sourceProof) != 64 {
		return ErrEvidence
	}
	path := filepath.Join(root, "source-proof")
	if wire, err := os.ReadFile(path); err == nil {
		if string(wire) != sourceProof+"\n" {
			return ErrEvidence
		}
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteString(sourceProof + "\n")
	return errors.Join(writeErr, file.Sync(), file.Close())
}

func (w *MembershipProjectionWorker) withLease(ctx context.Context, work membershipProjectionWork,
	build func(context.Context) error) error {
	buildCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	done := make(chan error, 1)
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
				if err := w.admission.renewMembershipProjectionWork(buildCtx, work); err != nil {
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

// Step performs at most one tenant generation. Existing current coverage is a
// valid no-op; otherwise the worker builds from protected immutable source cuts.
func (w *MembershipProjectionWorker) Step(ctx context.Context) (bool, error) {
	work, found, err := w.admission.claimMembershipProjectionWork(ctx)
	if err != nil || !found {
		return false, err
	}
	retry := func(cause error) (bool, error) {
		delay := time.Second
		if errors.Is(cause, ErrConflict) || errors.Is(cause, ErrBackpressure) {
			delay = 10 * time.Millisecond
		}
		_ = w.admission.releaseMembershipProjectionWork(context.Background(), work, delay)
		return true, cause
	}
	_, pending, err := w.admission.membershipBuild(ctx, work.Tenant)
	if err != nil {
		return retry(err)
	}
	if pending != nil {
		err = w.withLease(ctx, work, func(buildCtx context.Context) error {
			_, e := w.lake.resolveMembershipPending(buildCtx, work, pending)
			return e
		})
		if err != nil {
			return retry(err)
		}
	}
	sources, err := w.admission.MembershipProjectionSources(ctx, work.Tenant)
	if err != nil {
		return retry(err)
	}
	if published, publishedErr := w.admission.MembershipProjection(ctx, work.Tenant); publishedErr == nil {
		if !published.Projection.Covers(sources) {
			return retry(ErrConflict)
		}
		return true, w.admission.finishMembershipProjectionWork(ctx, work)
	} else if !errors.Is(publishedErr, sql.ErrNoRows) && !errors.Is(publishedErr, fieldvalue.ErrIncompleteCoverage) {
		return retry(publishedErr)
	}
	if err = os.MkdirAll(w.tempRoot, 0o700); err != nil {
		return retry(err)
	}
	if err = w.withLease(ctx, work, func(buildCtx context.Context) error {
		return w.build(buildCtx, work, sources)
	}); err != nil {
		return retry(err)
	}
	return true, w.admission.finishMembershipProjectionWork(ctx, work)
}

func (w *MembershipProjectionWorker) Run(ctx context.Context, poll, turnTimeout time.Duration, observe func(error)) error {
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
