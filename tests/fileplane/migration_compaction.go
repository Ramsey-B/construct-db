package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
	"jsonstorage/internal/execution/trino"
)

var ErrMigrationCapacity = errors.New("migration slice needs more capacity; no bounded packing headroom")

type migrationRebuild struct {
	Plan  SliceMaintenancePlan `json:"plan"`
	Epoch int64                `json:"epoch"`
	Split *SplitPlan           `json:"split,omitempty"` // active-ingestion controller only
	// Only the active-ingestion controller may stage without a domain fence.
	// A conflicting publication permits one fresh, exclusive attempt, not an
	// unbounded optimistic retry loop. Absent means the historical protocol.
	Optimistic bool `json:"optimistic,omitempty"`
}

func (r *migrationRebuild) validate(j *migrationJob) error {
	if _, err := r.Plan.maintenance().digest(); err != nil || r.Epoch <= 0 || r.Split != nil || r.Optimistic || !strings.HasPrefix(r.Plan.Operation, "pack-") {
		return ErrMigration
	}
	for _, d := range j.Targets {
		if d.Namespace == r.Plan.Namespace {
			return nil
		}
	}
	return ErrMigration
}

// Indexed route probes for <=64 keys, never a scan of all collection routes.
// At most sixteen affected slices are admitted to one migration batch.
func (p *Plane) migrationSlices(ctx context.Context, ns string, ms []CollectionMutation) ([]string, error) {
	if len(ms) == 0 || len(ms) > migrationBatchRecords {
		return nil, ErrMigration
	}
	var indices []int
	var tenants, prefixes []string
	for i, m := range ms {
		for _, prefix := range hashPrefixes(collectionRouteHash(m.Collection, m.ID)) {
			indices, tenants, prefixes = append(indices, i), append(tenants, m.Tenant), append(prefixes, prefix)
		}
	}
	rows, err := p.DB.QueryContext(ctx, `SELECT k.i,r.slice FROM unnest($2::int[],$3::text[],$4::text[]) k(i,tenant,prefix) JOIN qualification.file_routes r ON r.namespace=$1 AND r.tenant=k.tenant AND r.prefix=k.prefix AND r.retired IS NULL`, ns, indices, tenants, prefixes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen, slices := map[int]bool{}, map[string]bool{}
	for rows.Next() {
		var i int
		var slice string
		if err = rows.Scan(&i, &slice); err != nil {
			return nil, err
		}
		if i < 0 || i >= len(ms) || seen[i] {
			return nil, ErrMigration
		}
		seen[i], slices[slice] = true, true
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(seen) != len(ms) || len(slices) > 16 {
		return nil, ErrMigrationCapacity
	}
	var out []string
	for slice := range slices {
		out = append(out, slice)
	}
	sort.Strings(out)
	return out, nil
}

// Choose one rewrite before binding any copy operation/base. Six files leaves
// room below the eight-file limit for the writer's data + equality-delete files.
// Bytes trigger earlier packing; a fully packed large slice refuses, not loops.
func (p *Plane) prepareMigrationRebuild(ctx context.Context, j *migrationJob, mutations [][]CollectionMutation) (bool, error) {
	for i, d := range j.Targets {
		if len(mutations[i]) == 0 {
			continue
		}
		heads, err := loadCollectionHeads(ctx, p.DB, d.Namespace, mutations[i])
		if err != nil {
			return false, err
		}
		var physical []CollectionMutation
		for _, m := range mutations[i] {
			hash, _ := recordKeyHash(m.key())
			var old *CollectionHead
			if h, ok := heads[hash]; ok {
				old = &h
			}
			decision, e := decideCollectionMutation(m, old)
			if e != nil {
				return false, e
			}
			if decision.Physical {
				physical = append(physical, m)
			}
		}
		if len(physical) == 0 {
			continue // logical-only revision advances create no new files
		}
		base := map[string]string{}
		var raw, items string
		if err := p.DB.QueryRowContext(ctx, `SELECT raw_location,items_location FROM qualification.file_domains WHERE namespace=$1`, d.Namespace).Scan(&raw, &items); err != nil {
			return false, err
		}
		base["raw"], base["items"] = raw, items
		slices, err := p.migrationSlices(ctx, d.Namespace, physical)
		if err != nil {
			return false, err
		}
		for _, slice := range slices {
			r := &migrationRebuild{Plan: SliceMaintenancePlan{d.Namespace, "pack-" + uuid.NewString(), slice, base}}
			needed := false
			for _, stage := range []string{"raw", "items"} {
				meta, _, e := p.maintenanceMetadata(ctx, base[stage])
				if e != nil {
					return false, e
				}
				if meta.CurrentSnapshot() == nil {
					continue // fresh table; no files or rewrite yet
				}
				inv, e := p.PartitionInventory(ctx, r.Plan.maintenance(), stage)
				if e != nil {
					return false, e // already beyond the bounded rewrite; never bypass
				}
				if inv.FileBytes > 2<<20 && inv.Data+inv.Deletes <= 1 {
					return false, ErrMigrationCapacity
				}
				needed = needed || inv.Data+inv.Deletes >= 6 || inv.FileBytes > 2<<20
			}
			if !needed {
				continue
			}
			tx, err := p.DB.BeginTx(ctx, nil)
			if err != nil {
				return false, err
			}
			defer tx.Rollback()
			var active sql.NullString
			if err = tx.QueryRowContext(ctx, `SELECT epoch,active_op,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, d.Namespace).Scan(&r.Epoch, &active, &raw, &items); err != nil {
				return false, err
			}
			if active.Valid || raw != base["raw"] || items != base["items"] {
				return false, ErrMigration
			}
			var pins int
			if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, d.Namespace).Scan(&pins); err != nil {
				return false, err
			}
			if pins >= 8 {
				return false, ErrMigrationCapacity
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) SELECT d.namespace,$2,d.raw_snapshot,d.items_snapshot,r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE d.namespace=$1`, d.Namespace, r.Plan.Operation); err != nil {
				return false, err
			}
			if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_migration_rebuild_pins VALUES($1,$2,$3)`, j.ID, d.Namespace, r.Plan.Operation); err != nil {
				return false, err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, d.Namespace); err != nil {
				return false, err
			}
			data, _ := json.Marshal(r)
			result, e := tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET compaction=$3 WHERE id=$1 AND worker_epoch=$2 AND pending_reader=$4 AND compaction IS NULL AND coalesce(jsonb_array_length(pending->'plans'),0)=0`, j.ID, j.Epoch, data, j.Reader)
			if e = maintenanceOneRow(result, e); e != nil {
				return false, e
			}
			return true, tx.Commit()
		}
	}
	return false, nil
}

type migrationRebuildRunner struct {
	p            *Plane
	q            *trino.Client
	j            *migrationJob
	hooks        migrationHooks
	activeIngest bool
}

func (r *migrationRebuildRunner) fenceSQL() string {
	if r.activeIngest {
		return `SELECT 1 FROM qualification.file_ingest_rebuilds WHERE namespace=$6 AND token=$7 AND plan->'plan'->>'Operation'=$2`
	}
	return `SELECT 1 FROM qualification.file_domain_migrations WHERE id=$6 AND worker_epoch=$7 AND compaction->'plan'->>'Operation'=$2`
}

// Submission is durably marked before network IO. A lost ID is discovered by
// exact unique statement. Unknown/nonterminal/failed outcomes retain the job and
// pin; they never authorize another submission. Successful recovered statements
// still undergo the existing exact metadata hash/query-lineage validation.
func (r *migrationRebuildRunner) query(ctx context.Context, stage, statement string, observed func(string) error) (trino.Result, error) {
	m := r.j.Compaction.Plan
	step := "restore"
	if strings.HasPrefix(statement, "DELETE ") {
		step = "clear"
	}
	statement = fmt.Sprintf("/* migration-pack:%s:%s:%s */ %s", m.Operation, stage, step, statement)
	var saved, id string
	var done bool
	var count sql.NullInt64
	err := r.p.DB.QueryRowContext(ctx, `SELECT statement,query_id,done,update_count FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2 AND stage=$3 AND step=$4`, m.Namespace, m.Operation, stage, step).Scan(&saved, &id, &done, &count)
	fresh := errors.Is(err, sql.ErrNoRows)
	if err != nil && !fresh {
		return trino.Result{}, err
	}
	if fresh {
		res, e := r.p.DB.ExecContext(ctx, `INSERT INTO qualification.file_migration_rebuild_queries(namespace,operation,stage,step,statement) SELECT $1,$2,$3,$4,$5 WHERE EXISTS(`+r.fenceSQL()+`)`, m.Namespace, m.Operation, stage, step, statement, r.j.ID, r.j.Epoch)
		if e = maintenanceOneRow(res, e); e != nil {
			return trino.Result{}, e
		}
	} else if saved != statement {
		return trino.Result{}, ErrMigration
	}
	persistID := func(queryID string) error {
		res, e := r.p.DB.ExecContext(ctx, `UPDATE qualification.file_migration_rebuild_queries SET query_id=$5 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND step=$4 AND (query_id='' OR query_id=$5) AND EXISTS(`+r.fenceSQL()+`)`, m.Namespace, m.Operation, stage, step, queryID, r.j.ID, r.j.Epoch)
		if e = maintenanceOneRow(res, e); e != nil {
			return e
		}
		return observed(queryID)
	}
	var result trino.Result
	if fresh {
		result, err = r.q.QueryObserved(ctx, statement, persistID)
		if err != nil {
			return result, err
		}
		if r.hooks.compactionQuery != nil {
			if err = r.hooks.compactionQuery(r.j, stage, step); err != nil {
				return result, err
			}
		}
	} else {
		if id == "" {
			id, err = r.q.FindQuery(ctx, statement)
			if err != nil || id == "" {
				return result, ErrMigrationUncertain
			}
		}
		if !done {
			state, e := r.q.State(ctx, id)
			if e != nil || state != "FINISHED" {
				return result, ErrMigrationUncertain
			}
		}
		if err = persistID(id); err != nil {
			return result, err
		}
		result.ID = id
		if count.Valid {
			result.UpdateCount = &count.Int64
		}
	}
	res, err := r.p.DB.ExecContext(ctx, `UPDATE qualification.file_migration_rebuild_queries SET done=true,update_count=$5 WHERE namespace=$1 AND operation=$2 AND stage=$3 AND step=$4 AND EXISTS(`+r.fenceSQL()+`)`, m.Namespace, m.Operation, stage, step, result.UpdateCount, r.j.ID, r.j.Epoch)
	return result, maintenanceOneRow(res, err)
}

func (p *Plane) resumeMigrationRebuild(ctx context.Context, q *trino.Client, j *migrationJob, hooks migrationHooks) error {
	r := j.Compaction
	m := r.Plan.maintenance()
	var protected bool
	if err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_migration_rebuild_pins b JOIN qualification.file_reader_pins p USING(namespace,reader) WHERE b.migration=$1 AND b.namespace=$2 AND b.reader=$3)`, j.ID, m.Namespace, m.Operation).Scan(&protected); err != nil {
		return err
	}
	if !protected {
		return ErrMigration
	}
	digest, err := m.digest()
	if err != nil {
		return err
	}
	_, err = p.RecoverMaintenance(ctx, m)
	if errors.Is(err, sql.ErrNoRows) {
		runner := &migrationRebuildRunner{p: p, q: q, j: j, hooks: hooks}
		if err = p.stagePartitionTransformResume(ctx, q, m, r.Epoch, digest, nil, nil, true, runner); err != nil {
			return err
		}
		candidateBase := map[string]string{}
		for _, stage := range []string{"raw", "items"} {
			var location string
			if err = p.DB.QueryRowContext(ctx, `SELECT candidate FROM qualification.file_maintenance_candidates WHERE namespace=$1 AND operation=$2 AND stage=$3 AND terminal`, m.Namespace, m.Operation, stage).Scan(&location); err != nil {
				return err
			}
			candidateBase[stage] = location
		}
		for _, stage := range []string{"raw", "items"} {
			inv, e := p.PartitionInventory(ctx, MaintenancePlan{m.Namespace, m.Operation, m.Tenant, candidateBase}, stage)
			if e != nil {
				return e
			}
			if inv.Data+inv.Deletes >= 6 || inv.FileBytes > 2<<20 {
				return ErrMigrationCapacity // packing cannot create headroom; no rewrite loop
			}
		}
		// Retain the same operation, base, alias and writer epoch on retry. The
		// job token fences adoption even after loss of the worker advisory lock.
		err = p.adoptPartitionTransform(ctx, m, r.Epoch, digest, func(tx *sql.Tx) error {
			var token int64
			if e := tx.QueryRowContext(ctx, `SELECT worker_epoch FROM qualification.file_domain_migrations WHERE id=$1 AND compaction->'plan'->>'Operation'=$2 FOR UPDATE`, j.ID, m.Operation).Scan(&token); e != nil {
				return e
			}
			if token != j.Epoch {
				return ErrMigration
			}
			return nil
		}, nil, nil, true)
	}
	if err != nil {
		return err
	}
	if hooks.compactionPublished != nil {
		if err = hooks.compactionPublished(j); err != nil {
			return err
		}
	}
	if _, err = p.CloseLifecycleOperation(ctx, m.Namespace, m.Operation, r.Epoch); err != nil {
		return err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owner int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, m.Namespace).Scan(&owner); err != nil {
		return err
	}
	if owner != r.Epoch {
		return ErrMigration
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET compaction=NULL,compactions=compactions+1 WHERE id=$1 AND worker_epoch=$2 AND compaction->'plan'->>'Operation'=$3`, j.ID, j.Epoch, m.Operation)
	if err = maintenanceOneRow(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_migration_rebuild_queries WHERE namespace=$1 AND operation=$2`, m.Namespace, m.Operation); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_migration_rebuild_pins WHERE migration=$1`, j.ID); err != nil {
		return err
	}
	res, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, m.Namespace, m.Operation)
	if err = maintenanceOneRow(res, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, m.Namespace); err != nil {
		return err
	}
	return tx.Commit()
}

// Exact candidate file/byte admission, after durable stage receipts but BEFORE
// logical-head publication. A byte-heavy batch cannot publish an unreadable
// target even if its size was not predictable from JSON or compression ratios.
func (p *Plane) migrationPublicationBudget(ctx context.Context, plan CollectionPlan) error {
	if _, ok := ctx.Value(migrationPermitKey{}).(migrationPermit); !ok {
		return nil
	}
	slices, err := p.migrationSlices(ctx, plan.Namespace, plan.Mutations)
	if err != nil {
		return err
	}
	base := map[string]string{}
	for _, stage := range []string{"raw", "items"} {
		tbl, e := p.RecoverCollection(ctx, plan, stage)
		if e != nil {
			return e
		}
		base[stage] = tbl.MetadataLocation()
	}
	for _, slice := range slices {
		for _, stage := range []string{"raw", "items"} {
			if _, err = p.PartitionInventory(ctx, MaintenancePlan{plan.Namespace, plan.Operation, slice, base}, stage); err != nil {
				return err
			}
		}
	}
	return nil
}
