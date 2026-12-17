package fileplane

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"jsonstorage/internal/execution/trino"
)

func (p *Plane) readMigration(ctx context.Context, id string) (*migrationJob, error) {
	j := &migrationJob{ID: id}
	var targets, pending, compaction []byte
	var reader sql.NullString
	err := p.DB.QueryRowContext(ctx, `SELECT space,source,tenant,ownership,targets,phase,cursor,worker_epoch,pending,pending_reader,batches,read_statement,read_id,compaction FROM qualification.file_domain_migrations WHERE id=$1`, id).Scan(&j.Space, &j.Source, &j.Tenant, &j.Ownership, &targets, &j.Phase, &j.Cursor, &j.Epoch, &pending, &reader, &j.Batches, &j.ReadSQL, &j.ReadID, &compaction)
	if err != nil {
		return nil, err
	}
	j.Reader = reader.String
	if json.Unmarshal(targets, &j.Targets) != nil || len(j.Targets) != 2 {
		return nil, ErrMigration
	}
	if pending != nil {
		j.Pending = new(migrationBatch)
		if len(pending) > 512<<10 || json.Unmarshal(pending, j.Pending) != nil || validateMigrationBatch(j) != nil {
			return nil, ErrMigration
		}
	}
	if compaction != nil {
		j.Compaction = new(migrationRebuild)
		if len(compaction) > 32768 || json.Unmarshal(compaction, j.Compaction) != nil || j.Pending == nil || len(j.Pending.Plans) != 0 || j.Compaction.validate(j) != nil {
			return nil, ErrMigration
		}
	}
	return j, nil
}

func validateMigrationBatch(j *migrationJob) error {
	b := j.Pending
	if b == nil || b.ID == "" || j.Reader != "move-"+b.ID || len(b.Entries) == 0 || len(b.Entries) > migrationBatchRecords {
		return ErrMigration
	}
	last := ""
	size := 0
	for _, e := range b.Entries {
		h := e.Head
		hash, err := recordKeyHash(h.Key)
		if err != nil || e.Hash != hash || e.Hash <= last || h.Key.TenantID != j.Tenant || h.Revision <= 0 || h.ContentBytes < 0 || h.PayloadRevision > h.Revision || (h.Deleted && (h.ContentHash != "" || h.ContentBytes != 0)) {
			return ErrMigration
		}
		size += h.ContentBytes + len(h.Key.TenantID) + len(h.Key.CollectionID) + len(h.Key.RecordID)
		last = e.Hash
		owners := 0
		for _, d := range j.Targets {
			if e.Hash >= d.Lower && e.Hash < d.Upper {
				owners++
			}
		}
		if owners != 1 {
			return ErrMigration
		}
	}
	if size > migrationBatchBytes {
		return ErrMigration
	}
	return nil
}

func (p *Plane) captureMigrationBatch(ctx context.Context, j *migrationJob) (bool, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	b := &migrationBatch{ID: uuid.NewString()}
	err = tx.QueryRowContext(ctx, `SELECT d.raw_location,d.items_location,coalesce(d.raw_snapshot,0),coalesce(d.items_snapshot,0),r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE d.namespace=$1 FOR UPDATE OF d`, j.Source).Scan(&b.Source.RawLocation, &b.Source.ItemsLocation, &b.Source.RawSnapshot, &b.Source.ItemsSnapshot, &b.Source.RouteVersion)
	if err != nil {
		return false, err
	}
	var epoch int64
	var pending []byte
	if err = tx.QueryRowContext(ctx, `SELECT worker_epoch,pending FROM qualification.file_domain_migrations WHERE id=$1 FOR UPDATE`, j.ID).Scan(&epoch, &pending); err != nil {
		return false, err
	}
	if epoch != j.Epoch || pending != nil {
		return false, ErrMigration
	}
	statement := `SELECT h.key_hash,h.tenant,h.collection,h.record_id,h.revision,h.payload_revision,h.content_hash,h.content_bytes,h.deleted FROM qualification.file_collection_heads h WHERE h.namespace=$1 AND h.key_hash>$2 ORDER BY h.key_hash LIMIT 64`
	args := []any{j.Source, j.Cursor}
	if j.Phase == "catching_up" {
		statement = `SELECT h.key_hash,h.tenant,h.collection,h.record_id,h.revision,h.payload_revision,h.content_hash,h.content_bytes,h.deleted FROM (SELECT key_hash FROM qualification.file_domain_migration_dirty WHERE migration=$2 ORDER BY key_hash LIMIT 64) k LEFT JOIN qualification.file_collection_heads h ON h.namespace=$1 AND h.key_hash=k.key_hash ORDER BY k.key_hash`
		args = []any{j.Source, j.ID}
	}
	rows, err := tx.QueryContext(ctx, statement, args...)
	if err != nil {
		return false, err
	}
	size := 0
	for rows.Next() {
		var e migrationEntry
		h := &e.Head
		if err = rows.Scan(&e.Hash, &h.Key.TenantID, &h.Key.CollectionID, &h.Key.RecordID, &h.Revision, &h.PayloadRevision, &h.ContentHash, &h.ContentBytes, &h.Deleted); err != nil {
			break
		}
		n := h.ContentBytes + len(h.Key.TenantID) + len(h.Key.CollectionID) + len(h.Key.RecordID)
		if size+n > migrationBatchBytes {
			if len(b.Entries) == 0 {
				err = ErrMigration
			}
			break
		}
		size += n
		b.Entries = append(b.Entries, e)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return false, err
	}
	if len(b.Entries) == 0 {
		if j.Phase == "copying" {
			_, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET phase='catching_up' WHERE id=$1`, j.ID)
			if err != nil {
				return false, err
			}
			j.Phase = "catching_up"
			return true, tx.Commit()
		}
		return false, nil
	}
	j.Pending = b
	j.Reader = "move-" + b.ID
	if err = validateMigrationBatch(j); err != nil {
		return false, err
	}
	data, err := json.Marshal(b)
	if err != nil {
		return false, err
	}
	if len(data) > 256<<10 {
		return false, ErrMigration
	}
	var pins int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM qualification.file_reader_pins WHERE namespace=$1`, j.Source).Scan(&pins); err != nil {
		return false, err
	}
	if pins >= 8 {
		return false, ErrMigration
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_reader_pins(namespace,reader,raw_snapshot,items_snapshot,route_version) VALUES($1,$2,$3,$4,$5)`, j.Source, j.Reader, b.Source.RawSnapshot, b.Source.ItemsSnapshot, b.Source.RouteVersion); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, j.Source); err != nil {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET pending=$2,pending_reader=$3 WHERE id=$1`, j.ID, data, j.Reader); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// A retained unknown read prevents resubmission and source-pin release. Only a
// known terminal query permits retry. Absence from engine history is not proof.
func (p *Plane) reconcileMigrationRead(ctx context.Context, q *trino.Client, j *migrationJob) error {
	if j.ReadSQL == "" {
		return nil
	}
	id := j.ReadID
	if id == "" {
		var err error
		id, err = q.FindQuery(ctx, j.ReadSQL)
		if err != nil || id == "" {
			return ErrMigrationUncertain
		}
	}
	state, err := q.State(ctx, id)
	if err != nil || (state != "FINISHED" && state != "FAILED") {
		return ErrMigrationUncertain
	}
	r, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_statement='',read_id='' WHERE id=$1 AND worker_epoch=$2`, j.ID, j.Epoch)
	return maintenanceOneRow(r, err)
}

func (p *Plane) migrationRead(ctx context.Context, q *trino.Client, j *migrationJob, statement string) (trino.Result, error) {
	statement = "/* migration-read-" + uuid.NewString() + " */ " + statement
	if len(statement) > 128<<10 {
		return trino.Result{}, ErrMigration
	}
	r, err := p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_statement=$3,read_id='' WHERE id=$1 AND worker_epoch=$2 AND pending_reader=$4 AND read_statement=''`, j.ID, j.Epoch, statement, j.Reader)
	if err = maintenanceOneRow(r, err); err != nil {
		return trino.Result{}, err
	}
	out, err := q.QueryObserved(ctx, statement, func(id string) error {
		r, e := p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_id=$3 WHERE id=$1 AND worker_epoch=$2 AND read_statement=$4`, j.ID, j.Epoch, id, statement)
		return maintenanceOneRow(r, e)
	})
	if err != nil {
		return out, err
	}
	r, err = p.DB.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET read_statement='',read_id='' WHERE id=$1 AND worker_epoch=$2 AND read_statement=$3`, j.ID, j.Epoch, statement)
	return out, maintenanceOneRow(r, err)
}

func (p *Plane) migrationMutations(ctx context.Context, q *trino.Client, j *migrationJob) ([][]CollectionMutation, error) {
	b := j.Pending
	var valid bool
	err := p.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2 AND raw_snapshot=$3 AND items_snapshot=$4 AND route_version=$5)`, j.Source, j.Reader, b.Source.RawSnapshot, b.Source.ItemsSnapshot, b.Source.RouteVersion).Scan(&valid)
	if err != nil {
		return nil, err
	}
	if !valid {
		return nil, ErrMigration
	}
	byCollection := map[string][]string{}
	bodies := map[string]map[string]string{}
	for _, e := range b.Entries {
		h := e.Head
		if !h.Deleted {
			byCollection[h.Key.CollectionID] = append(byCollection[h.Key.CollectionID], h.Key.RecordID)
		}
	}
	var collections []string
	for col := range byCollection {
		collections = append(collections, col)
	}
	sort.Strings(collections)
	files := 0
	var bytes int64
	for _, col := range collections {
		ids := byCollection[col]
		sort.Strings(ids)
		a := &PreparedCollectionQuery{namespace: j.Source, tenant: j.Tenant, collection: col, pair: b.Source, InputFiles: files, InputBytes: bytes}
		result, n, size, e := p.hydrateCollectionIDsWithQuery(ctx, a, ids, func(ctx context.Context, s string) (trino.Result, error) { return p.migrationRead(ctx, q, j, s) })
		if e != nil {
			return nil, e
		}
		if e = verifyHydratedIDs(result.Rows, ids); e != nil {
			return nil, e
		}
		files += n
		bytes += size
		bodies[col] = map[string]string{}
		for _, row := range result.Rows {
			var id, body string
			if json.Unmarshal(row[0], &id) != nil || json.Unmarshal(row[1], &body) != nil {
				return nil, ErrMigration
			}
			bodies[col][id] = body
		}
	}
	mutations := make([][]CollectionMutation, 2)
	for _, e := range b.Entries {
		h := e.Head
		m := CollectionMutation{Tenant: j.Tenant, Collection: h.Key.CollectionID, ID: h.Key.RecordID, Revision: h.Revision, Delete: h.Deleted}
		if !h.Deleted {
			m.Body = bodies[m.Collection][m.ID]
			if len(m.Body) != h.ContentBytes || routeHash(m.Body) != h.ContentHash {
				return nil, ErrMigration
			}
		}
		for i, d := range j.Targets {
			if e.Hash >= d.Lower && e.Hash < d.Upper {
				mutations[i] = append(mutations[i], m)
			}
		}
	}
	return mutations, nil
}

// Persist exact bases/digests before publishing, and fence prior target writers
// on every resumed attempt. Reconstructed payloads must match the saved digest.
func (p *Plane) bindMigrationWrites(ctx context.Context, j *migrationJob, mutations [][]CollectionMutation) ([]CollectionPlan, []int64, error) {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	locks := append([]QueryDomain(nil), j.Targets...)
	sort.Slice(locks, func(i, k int) bool { return locks[i].Namespace < locks[k].Namespace })
	for _, d := range locks {
		var epoch int64
		if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, d.Namespace).Scan(&epoch); err != nil {
			return nil, nil, err
		}
	}
	var epoch int64
	var reader string
	if err = tx.QueryRowContext(ctx, `SELECT worker_epoch,pending_reader FROM qualification.file_domain_migrations WHERE id=$1 FOR UPDATE`, j.ID).Scan(&epoch, &reader); err != nil {
		return nil, nil, err
	}
	if epoch != j.Epoch || reader != j.Reader {
		return nil, nil, ErrMigration
	}
	var plans []CollectionPlan
	var epochs []int64
	saved := map[string]migrationTargetPlan{}
	for _, v := range j.Pending.Plans {
		saved[v.Namespace] = v
	}
	for i, d := range j.Targets {
		if len(mutations[i]) == 0 {
			continue
		}
		plan := CollectionPlan{Namespace: d.Namespace, Operation: fmt.Sprintf("move-%s-%d", j.Pending.ID, i), Mutations: mutations[i], Base: map[string]string{}}
		if v, ok := saved[d.Namespace]; ok {
			plan.Operation = v.Operation
			plan.Base = v.Base
		} else {
			if len(saved) > 0 {
				return nil, nil, ErrMigration
			}
			var raw, items string
			if err = tx.QueryRowContext(ctx, `SELECT raw_location,items_location FROM qualification.file_domains WHERE namespace=$1`, d.Namespace).Scan(&raw, &items); err != nil {
				return nil, nil, err
			}
			plan.Base["raw"], plan.Base["items"] = raw, items
		}
		digest, e := plan.digest()
		if e != nil {
			return nil, nil, e
		}
		if v, ok := saved[d.Namespace]; ok {
			if digest != v.Digest {
				return nil, nil, ErrMigration
			}
		} else {
			j.Pending.Plans = append(j.Pending.Plans, migrationTargetPlan{plan.Namespace, plan.Operation, plan.Base, digest})
		}
		var targetEpoch int64
		if err = tx.QueryRowContext(ctx, `UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=$1 RETURNING epoch`, d.Namespace).Scan(&targetEpoch); err != nil {
			return nil, nil, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migration_targets SET operation=$2,digest=$3,writer_epoch=$4 WHERE namespace=$1 AND migration=$5`, d.Namespace, plan.Operation, digest, targetEpoch, j.ID); err != nil {
			return nil, nil, err
		}
		plans = append(plans, plan)
		epochs = append(epochs, targetEpoch)
	}
	data, e := json.Marshal(j.Pending)
	if e != nil {
		return nil, nil, e
	}
	if len(data) > 256<<10 {
		return nil, nil, ErrMigration
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET pending=$2 WHERE id=$1`, j.ID, data); err != nil {
		return nil, nil, err
	}
	return plans, epochs, tx.Commit()
}

func (p *Plane) finishMigrationBatch(ctx context.Context, j *migrationJob, plans []CollectionPlan) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var ignored int64
	if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, j.Source).Scan(&ignored); err != nil {
		return err
	}
	var epoch int64
	var reader, readSQL string
	if err = tx.QueryRowContext(ctx, `SELECT worker_epoch,pending_reader,read_statement FROM qualification.file_domain_migrations WHERE id=$1 FOR UPDATE`, j.ID).Scan(&epoch, &reader, &readSQL); err != nil {
		return err
	}
	if epoch != j.Epoch || reader != j.Reader || readSQL != "" {
		return ErrMigration
	}
	for _, plan := range plans {
		heads, e := loadCollectionHeads(ctx, tx, plan.Namespace, plan.Mutations)
		if e != nil {
			return e
		}
		for _, m := range plan.Mutations {
			hash, _ := recordKeyHash(m.key())
			h, ok := heads[hash]
			content, size := mutationContent(m)
			if !ok || h.Key != m.key() || h.Revision != m.Revision || h.Deleted != m.Delete || h.ContentHash != content || h.ContentBytes != size {
				return ErrMigration
			}
		}
	}
	var hashes []string
	var revisions []int64
	for _, e := range j.Pending.Entries {
		hashes = append(hashes, e.Hash)
		revisions = append(revisions, e.Head.Revision)
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_domain_migration_dirty d USING unnest($2::text[],$3::bigint[]) h(hash,revision) WHERE d.migration=$1 AND d.key_hash=h.hash AND d.revision<=h.revision`, j.ID, hashes, revisions); err != nil {
		return err
	}
	cursor := j.Cursor
	if j.Phase == "copying" {
		cursor = hashes[len(hashes)-1]
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET cursor=$2,pending=NULL,pending_reader=NULL,batches=batches+1 WHERE id=$1`, j.ID, cursor); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migration_targets SET operation='',digest='' WHERE migration=$1`, j.ID); err != nil {
		return err
	}
	r, err := tx.ExecContext(ctx, `DELETE FROM qualification.file_reader_pins WHERE namespace=$1 AND reader=$2`, j.Source, j.Reader)
	if err = maintenanceOneRow(r, err); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_lifecycle_domains SET generation=generation+1 WHERE namespace=$1`, j.Source); err != nil {
		return err
	}
	return tx.Commit()
}

type migrationHooks struct {
	captured            func(*migrationJob) error
	bound               func(context.Context, *migrationJob, []CollectionPlan, []int64) error
	published           func(*migrationJob, int) error
	compactionQuery     func(*migrationJob, string, string) error
	compactionPublished func(*migrationJob) error
}

func (p *Plane) DomainMigrationStep(ctx context.Context, q *trino.Client, id string) (bool, error) {
	return p.domainMigrationStep(ctx, q, id, migrationHooks{})
}

func (p *Plane) domainMigrationStep(ctx context.Context, q *trino.Client, id string, hooks migrationHooks) (bool, error) {
	if id == "" || len(id) > 128 {
		return false, ErrMigration
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	// Idle jobs use a bounded existence probe, not a new lease/counter write or
	// publication lock every polling interval. A racing write is picked up next tick.
	status, err := p.ReadDomainMigrationStatus(ctx, id)
	if err != nil {
		return false, err
	}
	if status.CaughtUp || status.Phase == "activated" {
		return false, nil
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return false, err
	}
	// Always discard the dedicated session, including failed unlock/connection
	// loss. A session advisory lock must never leak back into the connection pool.
	var acquired bool
	defer func() {
		if acquired {
			// Closing the socket alone releases server locks asynchronously; a
			// rapid next step can otherwise contend with its own prior session.
			unlockCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			var released bool
			_ = conn.QueryRowContext(unlockCtx, `SELECT pg_advisory_unlock(hashtextextended('domain-migration:' || $1,0))`, id).Scan(&released)
			cancel()
		}
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		_ = conn.Close()
	}()
	if err = conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended('domain-migration:' || $1,0))`, id).Scan(&acquired); err != nil {
		return false, err
	}
	if !acquired {
		return false, ErrMigrationBusy
	}
	var token int64
	err = p.DB.QueryRowContext(ctx, `UPDATE qualification.file_domain_migrations j SET worker_epoch=worker_epoch+1 WHERE id=$1 AND phase<>'activated' AND EXISTS(SELECT 1 FROM qualification.file_query_spaces s WHERE s.space=j.space AND s.ownership=j.ownership) RETURNING worker_epoch`, id).Scan(&token)
	if err != nil {
		return false, err
	}
	j, err := p.readMigration(ctx, id)
	if err != nil {
		return false, err
	}
	if token != j.Epoch {
		return false, ErrMigration
	}
	if j.Compaction != nil {
		return true, p.resumeMigrationRebuild(ctx, q, j, hooks)
	}
	if err = p.reconcileMigrationRead(ctx, q, j); err != nil {
		return false, err
	}
	if j.Pending == nil {
		worked, e := p.captureMigrationBatch(ctx, j)
		if e != nil || j.Pending == nil {
			return worked, e
		}
	}
	if hooks.captured != nil {
		if err = hooks.captured(j); err != nil {
			return false, err
		}
	}
	mutations, err := p.migrationMutations(ctx, q, j)
	if err != nil {
		return false, err
	}
	if len(j.Pending.Plans) == 0 {
		needed, e := p.prepareMigrationRebuild(ctx, j, mutations)
		if e != nil || needed {
			return needed, e
		}
	}
	plans, epochs, err := p.bindMigrationWrites(ctx, j, mutations)
	if err != nil {
		return false, err
	}
	writeCtx := context.WithValue(ctx, migrationPermitKey{}, migrationPermit{j.ID, j.Epoch})
	if hooks.bound != nil {
		if err = hooks.bound(writeCtx, j, plans, epochs); err != nil {
			return false, err
		}
	}
	for i, plan := range plans {
		receipt, e := p.WriteCollection(writeCtx, plan, epochs[i])
		if e != nil {
			return false, e
		}
		if receipt.PhysicalChanges > 0 {
			if _, e = p.CloseLifecycleOperation(writeCtx, plan.Namespace, plan.Operation, epochs[i]); e != nil {
				return false, e
			}
		}
		if hooks.published != nil {
			if err = hooks.published(j, i); err != nil {
				return false, err
			}
		}
	}
	return true, p.finishMigrationBatch(ctx, j, plans)
}

type DomainMigrationStatus struct {
	Phase          string `json:"phase"`
	Batches        int64  `json:"batches"`
	Pending        bool   `json:"pending_batch"`
	Dirty          bool   `json:"pending_changes"`
	ReadUnresolved bool   `json:"read_outcome_unresolved"`
	CaughtUp       bool   `json:"caught_up_at_observation"`
	Compacting     bool   `json:"compacting"`
	Compactions    int64  `json:"compactions"`
}

func (p *Plane) ReadDomainMigrationStatus(ctx context.Context, id string) (DomainMigrationStatus, error) {
	var s DomainMigrationStatus
	err := p.DB.QueryRowContext(ctx, `SELECT phase,batches,pending IS NOT NULL,EXISTS(SELECT 1 FROM qualification.file_domain_migration_dirty WHERE migration=j.id),read_statement<>'',compaction IS NOT NULL,compactions FROM qualification.file_domain_migrations j WHERE id=$1`, id).Scan(&s.Phase, &s.Batches, &s.Pending, &s.Dirty, &s.ReadUnresolved, &s.Compacting, &s.Compactions)
	s.CaughtUp = err == nil && s.Phase == "catching_up" && !s.Pending && !s.Dirty && !s.ReadUnresolved && !s.Compacting
	return s, err
}

// Polling continues after catching up: new source writes enqueue more work.
// CaughtUp is observational, never permission to activate or stop tracking.
func (p *Plane) RunDomainMigration(ctx context.Context, q *trino.Client, id string, interval time.Duration, onError func(error)) error {
	return p.runDomainMigration(ctx, q, id, interval, onError, false)
}

// Explicitly enrolled jobs can opt into autonomous profiling and activation.
// Refused evidence never changes ownership. No extra service or model is used.
func (p *Plane) RunDomainMigrationWithActivation(ctx context.Context, q *trino.Client, id string, interval time.Duration, onError func(error)) error {
	if interval < 25*time.Millisecond || interval > time.Minute {
		return ErrMigration
	}
	j, err := p.readMigration(ctx, id)
	if err != nil {
		return err
	}
	workerCtx, stop := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	for _, target := range j.Targets {
		wg.Add(1)
		go func(ns string) {
			defer wg.Done()
			_ = p.RunCollectionProfiler(workerCtx, q, ns, interval, onError)
		}(target.Namespace)
	}
	return p.runDomainMigration(ctx, q, id, interval, onError, true)
}

func (p *Plane) runDomainMigration(ctx context.Context, q *trino.Client, id string, interval time.Duration, onError func(error), activate bool) error {
	if interval < 25*time.Millisecond || interval > time.Minute {
		return ErrMigration
	}
	timer := time.NewTicker(interval)
	defer timer.Stop()
	for {
		_, err := p.DomainMigrationStep(ctx, q, id)
		if err == nil && activate {
			var status DomainMigrationStatus
			status, err = p.ReadDomainMigrationStatus(ctx, id)
			if err == nil && status.CaughtUp {
				_, err = p.ActivateDomainMigration(ctx, id)
				if errors.Is(err, ErrMigrationNotReady) {
					err = nil // ordinary pending profiling/catch-up, not permission to bypass
				}
			}
		}
		if err != nil && !errors.Is(err, ErrMigrationBusy) && onError != nil {
			onError(err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
}
