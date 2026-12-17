package fileplane

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"jsonstorage/internal/execution/trino"
)

var ErrIngestBackpressure = errors.New("ingestion maintenance pending; retry with current publication base")

// Proactive thresholds, below the existing reader/rewrite hard bounds. Row
// pressure also subdivides highly compressible data before a byte limit notices.
const ingestSplitRows int64 = 8192

func ingestNeedsSplit(stage string, inv PartitionInventory) bool {
	return inv.FileBytes > 2<<20 || (stage == "raw" && inv.DataRows >= ingestSplitRows)
}

// Repeated rewrites are direct evidence of expensive update work. Subdivide
// larger units sooner, but do not create ever-smaller partitions for a hot key.
// This is a work-pressure heuristic, never a correctness/coverage assumption.
func ingestNeedsPressureSplit(stage string, inv PartitionInventory, packs int64) bool {
	return stage == "raw" && packs >= 4 && inv.DataRows >= 1024
}

const ingestMaintenanceSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_ingest_maintenance_domains(
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 rebuilds BIGINT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS qualification.file_ingest_maintenance_queue(
 namespace TEXT NOT NULL, slice TEXT NOT NULL, generation BIGINT NOT NULL DEFAULT 1,
 PRIMARY KEY(namespace,slice),
 FOREIGN KEY(namespace,slice) REFERENCES qualification.file_profile_jobs ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS qualification.file_ingest_rebuilds(
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_ingest_maintenance_domains,
 token BIGINT NOT NULL DEFAULT 0, plan JSONB NOT NULL,
 CHECK(octet_length(plan::text)<=32768)
);
ALTER TABLE qualification.file_ingest_rebuilds ADD COLUMN IF NOT EXISTS draining BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE qualification.file_ingest_maintenance_domains ADD COLUMN IF NOT EXISTS splits BIGINT NOT NULL DEFAULT 0;
ALTER TABLE qualification.file_ingest_maintenance_domains ADD COLUMN IF NOT EXISTS profiles_preserved BIGINT NOT NULL DEFAULT 0;
ALTER TABLE qualification.file_ingest_maintenance_domains ADD COLUMN IF NOT EXISTS units_preserved BIGINT NOT NULL DEFAULT 0;
ALTER TABLE qualification.file_ingest_maintenance_domains ADD COLUMN IF NOT EXISTS optimistic_conflicts BIGINT NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS qualification.file_ingest_abandoned (
 namespace TEXT NOT NULL REFERENCES qualification.file_ingest_maintenance_domains,
 operation TEXT NOT NULL, replacement TEXT NOT NULL, source_plan JSONB NOT NULL,
 PRIMARY KEY(namespace,operation), CHECK(octet_length(source_plan::text)<=32768)
);
ALTER TABLE qualification.file_profile_jobs ADD COLUMN IF NOT EXISTS packings BIGINT NOT NULL DEFAULT 0;`

// One-time domain policy enrollment, not a per-write/maintenance trigger. The
// existing profiler service drives the durable queue automatically thereafter.
func (p *Plane) EnableIngestionMaintenance(ctx context.Context, ns string) error {
	if !namespacePattern.MatchString(ns) {
		return ErrIngestBackpressure
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var count int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM (SELECT 1 FROM qualification.file_profile_jobs WHERE namespace=$1 LIMIT 4097) s`, ns).Scan(&count); err != nil {
		return err
	}
	if count > 4096 {
		return ErrIngestBackpressure
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_ingest_maintenance_domains(namespace) VALUES($1) ON CONFLICT DO NOTHING`, ns); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_ingest_maintenance_queue(namespace,slice) SELECT namespace,slice FROM qualification.file_profile_jobs WHERE namespace=$1 ON CONFLICT DO NOTHING`, ns)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func enqueueIngestMaintenance(ctx context.Context, tx *sql.Tx, ns string, slices []string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO qualification.file_ingest_maintenance_queue(namespace,slice) SELECT $1,s FROM unnest($2::text[]) s WHERE EXISTS(SELECT 1 FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1) ON CONFLICT(namespace,slice) DO UPDATE SET generation=file_ingest_maintenance_queue.generation+1`, ns, slices)
	return err
}

// Admission runs before writing files. Exact candidate admission below also
// prevents a byte-heavy operation from publishing an unreadable slice.
func (p *Plane) ingestWriteBudget(ctx context.Context, plan CollectionPlan) error {
	var enrolled, admitted bool
	err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1),EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1 AND operation=$2)`, plan.Namespace, plan.Operation).Scan(&enrolled, &admitted)
	if err != nil {
		return err
	}
	// A drain fence rejects NEW admissions, never an already admitted writer.
	// admitCollection still checks its exact digest/base/generation/epoch.
	if !enrolled || admitted {
		return nil
	}
	ms, err := plan.mutations()
	if err != nil {
		return err
	}
	if err = checkIngestReservation(ctx, p.DB, plan.Namespace, ms); err != nil {
		return err
	}
	// Reuse bounded indexed route resolution, never list all domain routes.
	for start := 0; start < len(ms); start += 64 {
		slices, err := p.migrationSlices(ctx, plan.Namespace, ms[start:min(start+64, len(ms))])
		if err != nil {
			return err
		}
		for _, slice := range slices {
			for _, stage := range []string{"raw", "items"} {
				meta, _, err := p.maintenanceMetadata(ctx, plan.Base[stage])
				if err != nil {
					return err
				}
				if meta.CurrentSnapshot() == nil {
					continue
				}
				inv, err := p.PartitionInventory(ctx, MaintenancePlan{plan.Namespace, plan.Operation, slice, plan.Base}, stage)
				if err != nil {
					return err
				}
				if inv.Data+inv.Deletes >= 6 || ingestNeedsSplit(stage, inv) {
					return ErrIngestBackpressure
				}
			}
		}
	}
	return nil
}

func (p *Plane) ingestPublicationBudget(ctx context.Context, plan CollectionPlan) error {
	var enrolled bool
	if err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_maintenance_domains WHERE namespace=$1)`, plan.Namespace).Scan(&enrolled); err != nil {
		return err
	}
	if !enrolled {
		return nil
	}
	base := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, err := p.RecoverCollection(ctx, plan, stage)
		if err != nil {
			return err
		}
		base[stage] = tbl.MetadataLocation()
	}
	ms, err := plan.mutations()
	if err != nil {
		return err
	}
	for start := 0; start < len(ms); start += 64 {
		slices, err := p.migrationSlices(ctx, plan.Namespace, ms[start:min(start+64, len(ms))])
		if err != nil {
			return err
		}
		for _, slice := range slices {
			for _, stage := range []string{"raw", "items"} {
				if _, err := p.PartitionInventory(ctx, MaintenancePlan{plan.Namespace, plan.Operation, slice, base}, stage); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type ingestHooks struct {
	Prepared, Published func() error
	Query               func(string, string) error
}

// One automatic turn may reserve and then resume ONE durable job. Do not leave
// a write-blocking reservation idle while the parent finishes a profiling unit.
// This is not an unbounded queue drain: no more than two fenced steps run, and
// the continuation re-reads the durable token, source and pin as usual.
func (p *Plane) ingestMaintenanceTurn(ctx context.Context, q *trino.Client, ns string, hooks ingestHooks) (bool, error) {
	worked, err := p.ingestMaintenanceStep(ctx, q, ns, hooks)
	if err != nil || !worked {
		return worked, err
	}
	var reserved bool
	if err = p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_ingest_rebuilds WHERE namespace=$1)`, ns).Scan(&reserved); err != nil {
		return true, err
	}
	if reserved {
		_, err = p.ingestMaintenanceStep(ctx, q, ns, hooks)
	}
	return true, err
}

func (p *Plane) ingestMaintenanceStep(ctx context.Context, q *trino.Client, ns string, hooks ingestHooks) (bool, error) {
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	defer conn.Raw(func(any) error { return driver.ErrBadConn })
	var locked bool
	if err = conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,7382))`, ns).Scan(&locked); err != nil || !locked {
		return false, err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(c, `SELECT pg_advisory_unlock(hashtextextended($1,7382))`, ns)
	}()
	var b []byte
	var token int64
	err = p.DB.QueryRowContext(ctx, `UPDATE qualification.file_ingest_rebuilds SET token=token+1 WHERE namespace=$1 RETURNING token,plan`, ns).Scan(&token, &b)
	if errors.Is(err, sql.ErrNoRows) {
		return p.prepareIngestRebuild(ctx, ns)
	}
	if err != nil {
		return false, err
	}
	var r migrationRebuild
	if len(b) > 32768 || json.Unmarshal(b, &r) != nil || r.Plan.Namespace != ns || r.Epoch <= 0 {
		return false, ErrIngestBackpressure
	}
	m := r.Plan.maintenance()
	digest, err := m.digest()
	if r.Split != nil {
		if r.Split.Namespace != ns || r.Split.Operation != m.Operation || r.Split.maintenance().Tenant != m.Tenant || r.Split.Base["raw"] != m.Base["raw"] || r.Split.Base["items"] != m.Base["items"] {
			return false, ErrIngestBackpressure
		}
		digest, err = r.Split.digest()
	}
	if err != nil {
		return false, err
	}
	var protected bool
	if err = p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2)`, ns, m.Operation).Scan(&protected); err != nil {
		return false, err
	}
	if !protected {
		return false, ErrIngestBackpressure
	}
	if hooks.Prepared != nil {
		if err = hooks.Prepared(); err != nil {
			return false, err
		}
	}
	if r.Split == nil {
		_, err = p.RecoverMaintenance(ctx, m)
	} else {
		_, err = p.RecoverSplit(ctx, *r.Split)
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Profiling may complete concurrently while the pinned source is being
		// rewritten. Carry only completed evidence; never delay physical repair
		// waiting for inference (which may itself be refused or uncertain).
		j := &migrationJob{ID: ns, Epoch: token, Compaction: &r}
		runner := &migrationRebuildRunner{p: p, q: q, j: j, activeIngest: true, hooks: migrationHooks{compactionQuery: func(_ *migrationJob, stage, step string) error {
			if hooks.Query != nil {
				return hooks.Query(stage, step)
			}
			return nil
		}}}
		var projection func(string) string
		if r.Split != nil {
			projections, e := p.splitProjections(ctx, q, *r.Split)
			if e != nil {
				return false, e
			}
			projection = func(stage string) string { return projections[stage] }
		}
		if err = p.stagePartitionTransformResume(ctx, q, m, r.Epoch, digest, projection, nil, true, runner); err != nil {
			return false, err
		}
		if r.Optimistic {
			ready, replaced, e := p.fenceOptimisticIngest(ctx, r, token)
			if e != nil || !ready {
				return replaced, e
			}
		}
		var carry *profileRewriteCarry
		if r.Split == nil {
			carry, err = p.prepareProfileRewriteCarry(ctx, r)
		} else {
			err = p.ingestSplitOutputBudget(ctx, *r.Split)
		}
		if err != nil {
			return false, err
		}
		err = p.adoptPartitionTransform(ctx, m, r.Epoch, digest, func(tx *sql.Tx) error {
			var valid bool
			e := tx.QueryRowContext(ctx, `SELECT token=$2 FROM qualification.file_ingest_rebuilds WHERE namespace=$1 FOR UPDATE`, ns, token).Scan(&valid)
			if e != nil {
				return e
			}
			if !valid {
				return ErrIngestBackpressure
			}
			if r.Split != nil {
				return r.Split.checkRoute(ctx, tx)
			}
			return nil
		}, func(tx *sql.Tx) error {
			if r.Split != nil {
				return publishSplitRoutes(ctx, tx, *r.Split, digest, nil)
			}
			if carry != nil {
				return carry.publish(ctx, tx, m)
			}
			return enqueueMaintainedProfile(ctx, tx, m)
		}, nil, true)
	}
	if err != nil {
		return false, err
	}
	if hooks.Published != nil {
		if err = hooks.Published(); err != nil {
			return false, err
		}
	}
	if _, err = p.CloseLifecycleOperation(ctx, ns, m.Operation, r.Epoch); err != nil {
		return false, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var epoch int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
		return false, err
	}
	if epoch != r.Epoch {
		return false, ErrIngestBackpressure
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_ingest_rebuilds WHERE namespace=$1 AND token=$2`, ns, token)
	if err = maintenanceOneRow(result, err); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2`, ns, m.Operation); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, ns, m.Operation); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, ns); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_ingest_maintenance_domains SET rebuilds=rebuilds+CASE WHEN $2 THEN 0 ELSE 1 END,splits=splits+CASE WHEN $2 THEN 1 ELSE 0 END WHERE namespace=$1`, ns, r.Split != nil); err != nil {
		return false, err
	}
	if r.Split == nil {
		if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_profile_jobs SET packings=packings+1 WHERE namespace=$1 AND slice=$2`, ns, m.Tenant); err != nil {
			return false, err
		}
	}
	return true, tx.Commit()
}

const ingestReservationLockSQL = `SELECT epoch,active_op,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE /* ingest reservation */`

func (p *Plane) prepareIngestRebuild(ctx context.Context, ns string) (bool, error) {
	var slice string
	var generation, epoch, packs int64
	var raw, items string
	err := p.DB.QueryRowContext(ctx, `SELECT q.slice,q.generation,d.epoch,d.raw_location,d.items_location,j.packings FROM qualification.file_ingest_maintenance_queue q JOIN qualification.file_domains d USING(namespace) JOIN qualification.file_profile_jobs j USING(namespace,slice) WHERE q.namespace=$1 AND d.active_op IS NULL AND NOT EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1 AND receipt IS NULL) AND NOT EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1 AND NOT closed) ORDER BY q.slice LIMIT 1`, ns).Scan(&slice, &generation, &epoch, &raw, &items, &packs)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	r := migrationRebuild{Plan: SliceMaintenancePlan{ns, "ingest-pack-" + uuid.NewString(), slice, map[string]string{"raw": raw, "items": items}}, Epoch: epoch, Optimistic: true}
	needed, split := false, false
	for _, stage := range []string{"raw", "items"} {
		meta, _, err := p.maintenanceMetadata(ctx, r.Plan.Base[stage])
		if err != nil {
			return false, err
		}
		if meta.CurrentSnapshot() == nil {
			continue
		}
		inv, err := p.PartitionInventory(ctx, r.Plan.maintenance(), stage)
		if err != nil {
			return false, err
		}
		split = split || ingestNeedsSplit(stage, inv) || ingestNeedsPressureSplit(stage, inv, packs)
		needed = needed || inv.Data+inv.Deletes >= 6 || split
	}
	if split {
		s := &SplitPlan{Namespace: ns, Operation: r.Plan.Operation, Base: r.Plan.Base}
		if err = p.DB.QueryRowContext(ctx, `SELECT r.tenant,r.prefix,d.version FROM qualification.file_routes r JOIN qualification.file_routing_domains d USING(namespace) WHERE r.namespace=$1 AND r.slice=$2 AND r.retired IS NULL`, ns, slice).Scan(&s.Tenant, &s.Prefix, &s.Version); err != nil {
			return false, err
		}
		if _, err = s.digest(); err != nil {
			return false, err
		}
		r.Split = s
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var lockedEpoch int64
	var active sql.NullString
	var lockedRaw, lockedItems string
	err = tx.QueryRowContext(ctx, ingestReservationLockSQL, ns).Scan(&lockedEpoch, &active, &lockedRaw, &lockedItems)
	if err != nil {
		return false, err
	}
	if lockedEpoch != epoch || active.Valid || lockedRaw != raw || lockedItems != items {
		return false, nil
	}
	// READ COMMITTED takes a snapshot at statement start, before a lock wait.
	// An admission inserts a separate row without changing the domain tuple.
	// Check dependencies in a NEW statement after acquiring the shared lock;
	// otherwise a writer admitted during the wait can be missed and stranded
	// against the old base by this rewrite. The lock prevents further admissions.
	var blocked bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1 AND receipt IS NULL) OR EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1 AND NOT closed)`, ns).Scan(&blocked)
	if err != nil {
		return false, err
	}
	if blocked {
		return false, nil
	}
	if r.Split != nil {
		if err = r.Split.checkRoute(ctx, tx); err != nil {
			return false, err
		}
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_ingest_maintenance_queue WHERE namespace=$1 AND slice=$2 AND generation=$3`, ns, slice, generation)
	if err != nil {
		return false, err
	}
	if err = maintenanceOneRow(res, nil); err != nil {
		return false, nil
	}
	if !needed {
		return true, tx.Commit()
	}
	var pins int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, ns).Scan(&pins); err != nil {
		return false, err
	}
	if pins >= 8 {
		return false, ErrIngestBackpressure
	}
	b, _ := json.Marshal(r)
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_ingest_rebuilds(namespace,plan) VALUES($1,$2)`, ns, b); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) SELECT d.namespace,$2,d.raw_snapshot,d.items_snapshot,r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE d.namespace=$1`, ns, r.Plan.Operation); err != nil {
		return false, err
	}
	// The durable job reserves only its selected slice during remote staging.
	// Domain-wide exclusion starts at the publication fence, or on the single
	// exclusive retry if an unrelated writer advances the source pair.
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, ns); err != nil {
		return false, err
	}
	return true, tx.Commit()
}
