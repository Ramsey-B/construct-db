package fileplane

// A bounded, coalescing slice queue on the qualification plane. Publication and
// invalidation share a transaction; background work never holds the domain lock.
import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/jsonprofile"
)

const profileJobsSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_profile_jobs (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_domains,
 slice TEXT NOT NULL, tenant TEXT NOT NULL, generation BIGINT NOT NULL DEFAULT 1 CHECK(generation>0),
 status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','ready','refused')),
 queued_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 summary JSONB, reason TEXT NOT NULL DEFAULT '',
 PRIMARY KEY(namespace,slice)
);
CREATE INDEX IF NOT EXISTS file_profile_pending ON qualification.file_profile_jobs(namespace,queued_at,slice) WHERE status='pending';
ALTER TABLE qualification.file_profile_jobs ADD COLUMN IF NOT EXISTS merge_state BYTEA;
CREATE INDEX IF NOT EXISTS file_profile_legacy_merge ON qualification.file_profile_jobs(namespace,queued_at,slice) WHERE status='ready' AND merge_state IS NULL;
CREATE INDEX IF NOT EXISTS file_profile_legacy_stream ON qualification.file_profile_jobs(namespace,queued_at,slice) WHERE status='refused' AND reason='profile total row or byte budget';
CREATE TABLE IF NOT EXISTS qualification.file_profile_attempts (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 token TEXT NOT NULL, reader TEXT NOT NULL, slice TEXT NOT NULL, tenant TEXT NOT NULL,
 generation BIGINT NOT NULL, raw_location TEXT NOT NULL, items_location TEXT NOT NULL,
 raw_snapshot BIGINT NOT NULL, items_snapshot BIGINT NOT NULL, route_version BIGINT NOT NULL,
 phase TEXT NOT NULL CHECK(phase IN ('prepared','submitted')), query_id TEXT NOT NULL DEFAULT '',
 submissions INTEGER NOT NULL DEFAULT 0
);
ALTER TABLE qualification.file_profile_attempts ADD COLUMN IF NOT EXISTS checkpoint BYTEA;`

func enqueueProfileSlices(ctx context.Context, tx *sql.Tx, ns string, tenants, slices []string) error {
	if len(slices) == 0 || len(slices) > 4096 || len(slices) != len(tenants) {
		return errors.New("profile enqueue budget")
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_jobs(namespace,tenant,slice)
 SELECT $1,t,s FROM unnest($2::text[],$3::text[]) v(t,s)
 ON CONFLICT(namespace,slice) DO UPDATE SET generation=file_profile_jobs.generation+1,status='pending',summary=NULL,merge_state=NULL,reason='',queued_at=CASE WHEN file_profile_jobs.status='pending' THEN file_profile_jobs.queued_at ELSE clock_timestamp() END`, ns, tenants, slices)
	if err != nil {
		return err
	}
	return enqueueIngestMaintenance(ctx, tx, ns, slices)
}

func enqueueCollectionProfiles(ctx context.Context, tx *sql.Tx, plan CollectionPlan) error {
	ms, err := plan.mutations()
	if err != nil {
		return err
	}
	targets := map[string]string{}
	var catalogTargets []catalogTarget
	for start := 0; start < len(ms); start += 64 {
		batch := ms[start:min(start+64, len(ms))]
		var indices []int64
		var tenants, prefixes []string
		for i, m := range batch {
			for _, prefix := range hashPrefixes(collectionRouteHash(m.Collection, m.ID)) {
				indices = append(indices, int64(i))
				tenants = append(tenants, m.Tenant)
				prefixes = append(prefixes, prefix)
			}
		}
		rows, e := tx.QueryContext(ctx, `SELECT c.i,r.slice,c.prefix FROM unnest($2::bigint[],$3::text[],$4::text[]) c(i,tenant,prefix) JOIN qualification.file_routing_domains d ON d.namespace=$1 JOIN LATERAL (SELECT slice FROM qualification.file_routes WHERE namespace=$1 AND tenant=c.tenant AND prefix=c.prefix AND born<=d.version AND (retired IS NULL OR retired>d.version) LIMIT 1) r ON true`, plan.Namespace, indices, tenants, prefixes)
		if e != nil {
			return e
		}
		seen := map[int]bool{}
		for rows.Next() {
			var i int
			var slice, prefix string
			if e = rows.Scan(&i, &slice, &prefix); e != nil {
				break
			}
			if i < 0 || i >= len(batch) || seen[i] {
				e = errors.New("profile enqueue ambiguous route")
				break
			}
			seen[i] = true
			targets[slice] = batch[i].Tenant
			catalogTargets = append(catalogTargets, catalogTarget{batch[i].key().Collection, prefix})
		}
		if e == nil {
			e = rows.Err()
		}
		rows.Close()
		if e != nil {
			return e
		}
		if len(seen) != len(batch) {
			return errors.New("profile enqueue missing route")
		}
	}
	var slices, tenants []string
	for slice := range targets {
		slices = append(slices, slice)
	}
	sort.Strings(slices)
	for _, slice := range slices {
		tenants = append(tenants, targets[slice])
	}
	if err = invalidateCatalog(ctx, tx, plan.Namespace, catalogTargets); err != nil {
		return err
	}
	return enqueueProfileSlices(ctx, tx, plan.Namespace, tenants, slices)
}

func enqueueSplitProfiles(ctx context.Context, tx *sql.Tx, s SplitPlan) error {
	var enrolled bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_collection_domains WHERE namespace=$1)`, s.Namespace).Scan(&enrolled); err != nil {
		return err
	}
	if !enrolled {
		return nil
	}
	if err := enqueueCatalogSplit(ctx, tx, s); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, s.Namespace, routeSlice(s.Tenant, s.Prefix)); err != nil {
		return err
	}
	var tenants, slices []string
	for _, digit := range "0123456789abcdef" {
		tenants = append(tenants, s.Tenant)
		slices = append(slices, routeSlice(s.Tenant, s.Prefix+string(digit)))
	}
	return enqueueProfileSlices(ctx, tx, s.Namespace, tenants, slices)
}

func enqueueMaintainedProfile(ctx context.Context, tx *sql.Tx, m MaintenancePlan) error {
	var tenant string
	err := tx.QueryRowContext(ctx, `SELECT r.tenant FROM qualification.file_routes r JOIN qualification.file_collection_domains c USING(namespace) WHERE r.namespace=$1 AND r.slice=$2 AND r.retired IS NULL`, m.Namespace, m.Tenant).Scan(&tenant)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return enqueueProfileSlices(ctx, tx, m.Namespace, []string{tenant}, []string{m.Tenant})
}

type profileAttempt struct {
	CollectionPaging                        bool
	Namespace, Token, Reader, Slice, Tenant string
	Prefix                                  string
	Generation                              int64
	Source                                  RoutedPublication
	Phase, QueryID                          string
	Submissions                             int
	Checkpoint                              []byte
}

type SliceProfile struct {
	CollectionPages string                `json:"collection_pages,omitempty"`
	CollectionCount int64                 `json:"collection_count,omitempty"`
	Version         string                `json:"version"`
	Slice           string                `json:"slice"`
	Generation      int64                 `json:"generation"`
	RawSnapshot     int64                 `json:"raw_snapshot"`
	RouteVersion    int64                 `json:"route_version"`
	Complete        bool                  `json:"coverage_complete"`
	Collections     []jsonprofile.Summary `json:"collections"`
	mergeState      []byte                // private BYTEA, deliberately excluded from public JSON
}

// Each namespace worker holds a session lock, not a row transaction, while doing
// IO. Tokens additionally fence a paused owner whose DB connection was lost.
func (p *Plane) profileClaim(ctx context.Context, ns string, retryFanout ...bool) (*profileAttempt, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	a := &profileAttempt{Namespace: ns, Token: uuid.NewString()}
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `UPDATE qualification.file_profile_attempts SET token=$2 WHERE namespace=$1 RETURNING reader,slice,tenant,generation,raw_location,items_location,raw_snapshot,items_snapshot,route_version,phase,query_id,submissions,checkpoint,collection_paging`, ns, a.Token).Scan(&a.Reader, &a.Slice, &a.Tenant, &a.Generation, &a.Source.RawLocation, &a.Source.ItemsLocation, &a.Source.RawSnapshot, &a.Source.ItemsSnapshot, &a.Source.RouteVersion, &a.Phase, &a.QueryID, &a.Submissions, &a.Checkpoint, &a.CollectionPaging)
	if err == nil {
		return a, tx.Commit()
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT slice,tenant,generation FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending' ORDER BY queued_at,slice LIMIT 1 FOR UPDATE`, ns).Scan(&a.Slice, &a.Tenant, &a.Generation)
	if errors.Is(err, sql.ErrNoRows) && len(retryFanout) > 0 && retryFanout[0] {
		err = tx.QueryRowContext(ctx, `UPDATE qualification.file_profile_jobs SET generation=generation+1,status='pending',summary=NULL,merge_state=NULL,reason='',queued_at=clock_timestamp() WHERE (namespace,slice)=(SELECT namespace,slice FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused' AND reason='profile collection fanout budget' ORDER BY queued_at,slice LIMIT 1 FOR UPDATE) RETURNING slice,tenant,generation`, ns).Scan(&a.Slice, &a.Tenant, &a.Generation)
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Retry one old total-budget refusal automatically. Page/field/scan
		// refusals are not retried; their safety limits have not changed.
		err = tx.QueryRowContext(ctx, `UPDATE qualification.file_profile_jobs SET generation=generation+1,status='pending',summary=NULL,merge_state=NULL,reason='',queued_at=clock_timestamp() WHERE (namespace,slice)=(SELECT namespace,slice FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused' AND reason='profile total row or byte budget' ORDER BY queued_at,slice LIMIT 1 FOR UPDATE) RETURNING slice,tenant,generation`, ns).Scan(&a.Slice, &a.Tenant, &a.Generation)
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Bounded, automatic upgrade of old summaries within this assigned
		// namespace. Do not scan every domain or require a caller to rewrite data.
		err = tx.QueryRowContext(ctx, `UPDATE qualification.file_profile_jobs SET generation=generation+1,status='pending',summary=NULL,reason='',queued_at=clock_timestamp() WHERE (namespace,slice)=(SELECT namespace,slice FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='ready' AND merge_state IS NULL ORDER BY queued_at,slice LIMIT 1 FOR UPDATE) RETURNING slice,tenant,generation`, ns).Scan(&a.Slice, &a.Tenant, &a.Generation)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
	}
	if err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT d.raw_location,d.items_location,d.raw_snapshot,d.items_snapshot,r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) JOIN qualification.file_lifecycle_domains l USING(namespace) WHERE namespace=$1`, ns).Scan(&a.Source.RawLocation, &a.Source.ItemsLocation, &a.Source.RawSnapshot, &a.Source.ItemsSnapshot, &a.Source.RouteVersion)
	if err != nil {
		return nil, err
	}
	var count int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&count); err != nil {
		return nil, err
	}
	if count >= 8 {
		return nil, errors.New("profile reader pin budget")
	}
	a.Reader = "profile-" + uuid.NewString()
	a.Phase = "prepared"
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) VALUES($1,$2,$3,$4,$5)`, ns, a.Reader, a.Source.RawSnapshot, a.Source.ItemsSnapshot, a.Source.RouteVersion)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_profile_attempts(namespace,token,reader,slice,tenant,generation,raw_location,items_location,raw_snapshot,items_snapshot,route_version,phase) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, ns, a.Token, a.Reader, a.Slice, a.Tenant, a.Generation, a.Source.RawLocation, a.Source.ItemsLocation, a.Source.RawSnapshot, a.Source.ItemsSnapshot, a.Source.RouteVersion, a.Phase)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, ns)
	if err != nil {
		return nil, err
	}
	return a, tx.Commit()
}

func (p *Plane) profileFinish(ctx context.Context, a *profileAttempt, summary *SliceProfile, reason string) error {
	var data []byte
	var err error
	status := "refused"
	if summary != nil {
		if summary.CollectionPages != "" {
			err = validatePagedProfile(a, summary)
		} else {
			_, err = decodeSliceEvidence(summary, summary.mergeState)
		}
		if err != nil {
			return err
		}
		data, err = json.Marshal(summary)
		if err != nil {
			return err
		}
		if len(data) > 1<<20 {
			return errors.New("profile summary byte budget")
		}
		status = "ready"
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, a.Namespace).Scan(&epoch); err != nil {
		return err
	}
	if summary != nil && summary.CollectionPages != "" {
		var yes bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$2 AND reader=$3 AND collection_done AND collection_count=$4 AND collection_complete=$5)`, a.Namespace, a.Token, summary.CollectionPages, summary.CollectionCount, summary.Complete).Scan(&yes); err != nil {
			return err
		}
		if !yes {
			return jsonprofile.ErrEvidence
		}
	}
	r, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_profile_attempts WHERE namespace=$1 AND token=$2`, a.Namespace, a.Token)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	// New writes invalidate the generation; splits remove the parent's row.
	// Either case discards this output, but never loses the newer queued work.
	var private []byte
	if summary != nil {
		private = summary.mergeState
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET status=$4,summary=$5,reason=$6,merge_state=$7 WHERE namespace=$1 AND slice=$2 AND generation=$3`, a.Namespace, a.Slice, a.Generation, status, data, reason, private)
	if err != nil {
		return err
	}
	// A repeatedly dirtied slice must yield its queue position after an attempt,
	// rather than monopolizing this worker while unrelated pending slices wait.
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET queued_at=clock_timestamp() WHERE namespace=$1 AND slice=$2 AND generation<>$3 AND status='pending'`, a.Namespace, a.Slice, a.Generation)
	if err != nil {
		return err
	}
	r, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, a.Namespace, a.Reader)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, a.Namespace)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// No samples or private sketch hashes enter model-facing output. Private merge
// state is stored separately. Both public and private serialized bytes are capped.
func profileResult(a *profileAttempt, result trino.Result) (*SliceProfile, error) {
	if len(result.Rows) > 1024 {
		return nil, errors.New("profile row budget")
	}
	profiles := map[string]*jsonprofile.Profiler{}
	bytes := 0
	limits := jsonprofile.DefaultLimits()
	limits.Fields = 64
	limits.MetadataBytes = 32 << 10
	limits.Records = 1024
	for _, row := range result.Rows {
		if len(row) != 2 {
			return nil, errors.New("profile result shape")
		}
		var collection, body string
		if err := json.Unmarshal(row[0], &collection); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(row[1], &body); err != nil {
			return nil, err
		}
		bytes += len(collection) + len(body)
		if bytes > 4<<20 {
			return nil, errors.New("profile raw response budget")
		}
		prof := profiles[collection]
		if prof == nil {
			if len(profiles) >= 32 {
				return nil, errors.New("profile collection fanout budget")
			}
			var err error
			prof, err = jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: a.Tenant, CollectionID: collection}, Slice: a.Slice, Snapshot: fmt.Sprintf("%s@%d", a.Namespace, a.Source.RawSnapshot)}, limits)
			if err != nil {
				return nil, err
			}
			profiles[collection] = prof
		}
		if err := prof.Observe([]byte(body)); err != nil && !errors.Is(err, jsonprofile.ErrIncomplete) {
			return nil, err
		}
	}
	return profileSummary(a, profiles)
}

func profileSummary(a *profileAttempt, profiles map[string]*jsonprofile.Profiler) (*SliceProfile, error) {
	evidence := map[string]*jsonprofile.Evidence{}
	for name, prof := range profiles {
		e, err := prof.Evidence(a.Prefix)
		if err != nil {
			return nil, err
		}
		evidence[name] = e
	}
	return profileEvidenceSummary(a, evidence)
}

func profileEvidenceSummary(a *profileAttempt, profiles map[string]*jsonprofile.Evidence) (*SliceProfile, error) {
	out := &SliceProfile{Version: "slice-profile-v1", Slice: a.Slice, Generation: a.Generation, RawSnapshot: a.Source.RawSnapshot, RouteVersion: a.Source.RouteVersion, Complete: true, Collections: []jsonprofile.Summary{}}
	var names []string
	for name := range profiles {
		names = append(names, name)
	}
	sort.Strings(names)
	private := sliceEvidenceWire{Version: "slice-profile-merge-v1", Partition: a.Prefix, Collections: []json.RawMessage{}}
	for _, name := range names {
		s := profiles[name].Summary()
		out.Complete = out.Complete && s.Complete
		out.Collections = append(out.Collections, s)
		data, err := profiles[name].EncodePrivate()
		if err != nil {
			return nil, err
		}
		private.Collections = append(private.Collections, data)
	}
	data, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if len(data) > 1<<20 {
		return nil, errors.New("profile summary byte budget")
	}
	private.PublicDigest = fmt.Sprintf("%x", sha256.Sum256(data))
	out.mergeState, err = json.Marshal(private)
	if err != nil {
		return nil, err
	}
	if len(out.mergeState) > maxSliceEvidenceBytes {
		return nil, errors.New("profile private merge byte budget")
	}
	return out, nil
}

const maxSliceEvidenceBytes = 4 << 20

type sliceEvidenceWire struct {
	Version      string            `json:"version"`
	Partition    string            `json:"partition"`
	PublicDigest string            `json:"public_digest"`
	Collections  []json.RawMessage `json:"collections"`
}

func decodeSliceEvidence(summary *SliceProfile, data []byte) ([]*jsonprofile.Evidence, error) {
	if summary != nil && summary.CollectionPages != "" {
		return nil, errors.New("paged slice evidence requires collection-scoped read")
	}
	if summary == nil || len(data) == 0 || len(data) > maxSliceEvidenceBytes {
		return nil, jsonprofile.ErrEvidence
	}
	var private sliceEvidenceWire
	if err := json.Unmarshal(data, &private); err != nil {
		return nil, err
	}
	public, err := json.Marshal(summary)
	if err != nil {
		return nil, err
	}
	if private.Version != "slice-profile-merge-v1" || private.PublicDigest != fmt.Sprintf("%x", sha256.Sum256(public)) || len(private.Collections) != len(summary.Collections) || len(private.Collections) > 32 {
		return nil, jsonprofile.ErrEvidence
	}
	var out []*jsonprofile.Evidence
	for i, data := range private.Collections {
		e, err := jsonprofile.DecodeEvidence(data)
		if err != nil {
			return nil, err
		}
		got, _ := json.Marshal(e.Summary())
		want, _ := json.Marshal(summary.Collections[i])
		if string(got) != string(want) || e.Partition() != private.Partition {
			return nil, jsonprofile.ErrEvidence
		}
		out = append(out, e)
	}
	return out, nil
}

var ErrProfileUncertain = errors.New("profile query outcome unknown; keep durable pin")

// Hooks are qualification fault injection, not scheduling or production input.
type profileHooks struct {
	UnitPageStaged          func(*profileAttempt)
	CollectionPageCommitted func(*profileAttempt)
	Claimed                 func(*profileAttempt)
	Submitted               func(*profileAttempt)
	Result                  func(*profileAttempt)
	Checkpointed            func(*profileAttempt)
	Measured                func(profilePageMeasurement)
	Superseded              func(*profileAttempt)
	UnitMeasured            func(profileUnitMeasurement)
	UnitCommitted           func(*profileAttempt)
	CatalogMeasured         func(catalogStepMeasurement)
	StageMeasured           func(string, time.Duration)
}

// Qualification-only wall time, including waits; not CPU time. Stages can nest
// (step_total includes everything) and must not be summed as exclusive time.
func (h profileHooks) stage(name string) func() {
	if h.StageMeasured == nil {
		return func() {}
	}
	start := time.Now()
	return func() { h.StageMeasured(name, time.Since(start)) }
}

type catalogStepMeasurement struct {
	Status string // prepared status, not a claim of successful publication
	WallMS int64
}

// Qualification-only observations: no raw values, extra SQL, persistence or
// scheduling decisions. Nil hooks leave the ordinary worker unchanged.
type profilePageMeasurement struct {
	Stats           trino.Stats
	Rows            int
	DecodedBytes    int64
	CheckpointBytes int
	EOF             bool
}

func (p *Plane) profileStep(ctx context.Context, q *trino.Client, ns string, hooks profileHooks) (bool, error) {
	return p.profileStepMode(ctx, q, ns, hooks, false)
}

func (p *Plane) profileStepMode(ctx context.Context, q *trino.Client, ns string, hooks profileHooks, native bool) (bool, error) {
	return p.profileStepCached(ctx, q, ns, hooks, native, nil)
}

func (p *Plane) profileStepCached(ctx context.Context, q *trino.Client, ns string, hooks profileHooks, native bool, cache *nativeProfilePlanCache) (bool, error) {
	defer hooks.stage("step_total")()
	if !namespacePattern.MatchString(ns) {
		return false, errors.New("profile namespace")
	}
	// A negative hint only defers work until the next poll. Never use it to
	// authorize publication or discard an attempt. Positive hints still pass
	// through the session fence and the authoritative claim transaction.
	preflightDone := hooks.stage("queue_probe")
	var queued bool
	err := p.DB.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM qualification.file_profile_attempts WHERE namespace=$1) OR
 EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='pending') OR
 EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused' AND reason='profile total row or byte budget') OR
 EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='ready' AND merge_state IS NULL) OR
 ($2 AND EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND status='refused' AND reason='profile collection fanout budget'))`, ns, native).Scan(&queued)
	preflightDone()
	if err != nil || !queued {
		cache.clear()
		return false, err
	}
	lockedAt := hooks.stage("session_lock")
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	// Discard this dedicated session even on uncertain unlock/connection errors.
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	var locked bool
	if err = conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,7371))`, ns).Scan(&locked); err != nil {
		return false, err
	}
	if !locked {
		lockedAt()
		return false, nil
	}
	lockedAt()
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, `SELECT pg_advisory_unlock(hashtextextended($1,7371))`, ns)
	}()
	claimDone := hooks.stage("claim")
	a, err := p.profileClaim(ctx, ns, native)
	claimDone()
	if err != nil || a == nil {
		cache.clear()
		return false, err
	}
	if hooks.Claimed != nil {
		hooks.Claimed(a)
	}
	if a.Phase == "submitted" {
		if a.QueryID == "" {
			return false, ErrProfileUncertain
		}
		state, e := q.State(ctx, a.QueryID)
		if e != nil {
			return false, ErrProfileUncertain
		}
		if state != "FINISHED" && state != "FAILED" {
			return false, nil
		}
		// Terminal read-only query: results may be lost, but replay is safe. No
		// retry is authorized from elapsed time, cancellation ACK or absent history.
		if a.Submissions >= 3 {
			return true, p.profileFinish(ctx, a, nil, "terminal query retry budget")
		}
		r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET phase='prepared',query_id='' WHERE namespace=$1 AND token=$2`, ns, a.Token)
		if e = maintenanceOneRow(r, e); e != nil {
			return false, e
		}
	}
	// Only a prepared or proven-terminal attempt may release its pin. Stop
	// obsolete work between pages rather than scanning an entire old snapshot.
	var current bool
	if err = p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2 AND generation=$3 AND status='pending')`, ns, a.Slice, a.Generation).Scan(&current); err != nil {
		return false, err
	}
	if !current {
		cache.clear()
		if hooks.Superseded != nil {
			hooks.Superseded(a)
		}
		return true, p.profileFinish(ctx, a, nil, "superseded generation")
	}
	// Resolve the historical prefix before decoding source-bound checkpoint state.
	err = p.DB.QueryRowContext(ctx, `SELECT prefix FROM qualification.file_routes WHERE namespace=$1 AND tenant=$2 AND slice=$3 AND born<=$4 AND (retired IS NULL OR retired>$4)`, a.Namespace, a.Tenant, a.Slice, a.Source.RouteVersion).Scan(&a.Prefix)
	if err != nil {
		return false, err
	}
	// Existing SQL checkpoints finish under their original cursor contract.
	// Fresh automatic work uses immutable file/delete units; durable unit cache
	// entries are its checkpoint and no engine query is submitted by that path.
	if native && len(a.Checkpoint) == 0 {
		return p.nativeProfileStep(ctx, a, hooks, cache)
	}
	cache.clear()
	base := map[string]string{"raw": a.Source.RawLocation, "items": a.Source.ItemsLocation}
	inventoryDone := hooks.stage("inventory")
	_, err = p.PartitionInventory(ctx, MaintenancePlan{ns, "profile", a.Slice, base}, "raw")
	inventoryDone()
	if err != nil {
		return true, p.profileFinish(ctx, a, nil, "inventory unavailable or admission budget")
	}
	progress, profiles, err := restoreProfileProgress(a)
	if err != nil {
		return true, p.profileFinish(ctx, a, nil, "invalid profile checkpoint")
	}
	r, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET phase='submitted',query_id='',submissions=submissions+1 WHERE namespace=$1 AND token=$2 AND phase='prepared'`, ns, a.Token)
	if err = maintenanceOneRow(r, err); err != nil {
		return false, err
	}
	a.Phase = "submitted"
	a.QueryID = ""
	if hooks.Submitted != nil {
		hooks.Submitted(a)
	}
	result, err := q.QueryObserved(ctx, profilePageSQL(a, progress), func(id string) error {
		r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET query_id=$3 WHERE namespace=$1 AND token=$2 AND phase='submitted'`, ns, a.Token, id)
		return maintenanceOneRow(r, e)
	})
	if err != nil {
		return false, err
	} // retain attempt/pin until proven terminal
	if hooks.Result != nil {
		hooks.Result(a)
	}
	beforeBytes := progress.Bytes
	e := consumeProfilePage(a, progress, profiles, result)
	if e != nil {
		return true, p.profileFinish(ctx, a, nil, e.Error())
	}
	summary, e := profileEvidenceSummary(a, profiles)
	if e != nil {
		return true, p.profileFinish(ctx, a, nil, e.Error())
	}
	if len(result.Rows) == 0 {
		if hooks.Measured != nil {
			hooks.Measured(profilePageMeasurement{Stats: result.Stats, EOF: true})
		}
		return true, p.profileFinish(ctx, a, summary, "")
	}
	progress.Summary, progress.Private = summary, summary.mergeState
	checkpoint, e := encodeProfileProgress(progress)
	if e != nil {
		return true, p.profileFinish(ctx, a, nil, e.Error())
	}
	// Cursor and sketches advance together only after a terminal successful read.
	// A crash before this UPDATE replays the page; after it resumes the next page.
	r, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_profile_attempts SET checkpoint=$3,phase='prepared',query_id='',submissions=0 WHERE namespace=$1 AND token=$2 AND phase='submitted'`, ns, a.Token, checkpoint)
	if err = maintenanceOneRow(r, err); err != nil {
		return false, err
	}
	if hooks.Checkpointed != nil {
		hooks.Checkpointed(a)
	}
	if hooks.Measured != nil {
		hooks.Measured(profilePageMeasurement{result.Stats, len(result.Rows), progress.Bytes - beforeBytes, len(checkpoint), profilePageComplete(result)})
	}
	if profilePageComplete(result) {
		return true, p.profileFinish(ctx, a, summary, "")
	}
	return true, nil
}

// Automatic bounded poll loop; callers start it once, not after every write.
// An uncertain remote query retains its pin and surfaces an error; it is never
// treated as finished merely because a worker lease or timeout elapsed.
func (p *Plane) RunCollectionProfiler(ctx context.Context, q *trino.Client, ns string, interval time.Duration, onError func(error)) error {
	return p.runCollectionProfiler(ctx, q, ns, interval, onError, profileHooks{})
}

func (p *Plane) runCollectionProfiler(ctx context.Context, q *trino.Client, ns string, interval time.Duration, onError func(error), hooks profileHooks) error {
	if interval < 25*time.Millisecond || interval > time.Minute {
		return errors.New("profile polling interval budget")
	}
	timer := time.NewTicker(interval)
	planCache := &nativeProfilePlanCache{}
	defer timer.Stop()
	type maintenanceResult struct {
		worked bool
		err    error
	}
	var maintenance <-chan maintenanceResult
	// At most one maintenance turn and one profile/catalog step are in flight.
	// Await the child on shutdown before the caller can close the database.
	defer func() {
		if maintenance != nil {
			<-maintenance
		}
	}()
	reportMaintenance := func(r maintenanceResult) {
		if r.err != nil && onError != nil {
			onError(r.err)
		}
	}
	for {
		if maintenance == nil {
			ch := make(chan maintenanceResult, 1)
			maintenance = ch
			go func() {
				stepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
				defer cancel()
				worked, err := p.ingestMaintenanceTurn(stepCtx, q, ns, ingestHooks{})
				ch <- maintenanceResult{worked, err}
			}()
		}
		stepCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		worked, err := p.profileStepCached(stepCtx, q, ns, hooks, true, planCache)
		cancel()
		if err != nil && onError != nil {
			onError(err)
		}
		// A bounded metadata-only step follows every leaf step, even if a raw
		// query is uncertain. No model call or additional service is required.
		catalogCtx, catalogCancel := context.WithTimeout(ctx, 30*time.Second)
		var catalogErr error
		catalogWorked := false
		for i := 0; i < 16; i++ {
			var worked bool
			var measured catalogStepMeasurement
			var prepared func(*catalogAttempt)
			var started time.Time
			if hooks.CatalogMeasured != nil {
				started = time.Now()
				prepared = func(a *catalogAttempt) { measured.Status = a.Status }
			}
			worked, catalogErr = p.catalogStep(catalogCtx, ns, prepared)
			if hooks.CatalogMeasured != nil {
				measured.WallMS = time.Since(started).Milliseconds()
				hooks.CatalogMeasured(measured)
			}
			catalogWorked = catalogWorked || worked
			if catalogErr != nil || !worked {
				break
			}
		}
		catalogCancel()
		if catalogErr != nil && onError != nil {
			onError(catalogErr)
		}
		var maintenanceWorked bool
		var maintenanceErr error
		select {
		case r := <-maintenance:
			maintenance = nil
			maintenanceWorked, maintenanceErr = r.worked, r.err
			reportMaintenance(r)
		default:
		}
		if ctx.Err() == nil && err == nil && catalogErr == nil && maintenanceErr == nil && (worked || catalogWorked || maintenanceWorked) {
			continue // idle polling must not add a delay to every bounded work unit
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case r := <-maintenance:
			maintenance = nil
			reportMaintenance(r)
			if r.err != nil || !r.worked {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
				}
			}
		case <-timer.C:
		}
	}
}

func (p *Plane) ReadSliceProfile(ctx context.Context, ns, slice string) (status string, summary *SliceProfile, reason string, err error) {
	var data []byte
	err = p.DB.QueryRowContext(ctx, `SELECT status,summary,reason FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&status, &data, &reason)
	if err != nil {
		return
	}
	if status == "ready" {
		summary = new(SliceProfile)
		err = json.Unmarshal(data, summary)
	}
	return
}

// ReadSliceEvidence is trusted background-worker access, not a model/API route.
// Old summaries without merge state fail closed; they require a bounded rebuild.
// Summary and private state are fetched in one statement so generations cannot mix.
func (p *Plane) ReadSliceEvidence(ctx context.Context, ns, slice string) (status string, evidence []*jsonprofile.Evidence, err error) {
	var public, private []byte
	err = p.DB.QueryRowContext(ctx, `SELECT status,summary,merge_state FROM qualification.file_profile_jobs WHERE namespace=$1 AND slice=$2`, ns, slice).Scan(&status, &public, &private)
	if err != nil || status != "ready" {
		return
	}
	var summary SliceProfile
	if err = json.Unmarshal(public, &summary); err != nil {
		return
	}
	evidence, err = decodeSliceEvidence(&summary, private)
	return
}
