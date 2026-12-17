package fileplane

// Qualification authority for collection mutations. No raw payload is stored in
// PostgreSQL. Logical revisions may advance without a new analytical snapshot.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"jsonstorage/internal/jsonprofile"
)

const collectionAdmissionSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_collection_authority (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 generation BIGINT NOT NULL DEFAULT 1 CHECK(generation>0)
);
CREATE TABLE IF NOT EXISTS qualification.file_collection_heads (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_authority,
 key_hash TEXT NOT NULL CHECK(length(key_hash)=64),
 tenant TEXT NOT NULL, collection TEXT NOT NULL, record_id TEXT NOT NULL,
 revision BIGINT NOT NULL CHECK(revision>0), payload_revision BIGINT NOT NULL CHECK(payload_revision>=0),
 content_hash TEXT NOT NULL, content_bytes INTEGER NOT NULL CHECK(content_bytes>=0), deleted BOOLEAN NOT NULL,
 PRIMARY KEY(namespace,key_hash)
);
CREATE TABLE IF NOT EXISTS qualification.file_collection_admissions (
 namespace TEXT NOT NULL REFERENCES qualification.file_collection_authority,
 operation TEXT NOT NULL, digest TEXT NOT NULL, base_generation BIGINT NOT NULL,
 decisions JSONB NOT NULL, receipt JSONB,
 PRIMARY KEY(namespace,operation)
);`

var ErrCollectionRevision = errors.New("stale or conflicting collection revision")
var ErrCollectionAdmission = errors.New("collection admission generation, base or identity mismatch")
var ErrCollectionNoPhysicalWork = errors.New("no physical changes; publish collection authority only")
var ErrCollectionCommitted = errors.New("collection operation already published")
var ErrCollectionReconcile = errors.New("prepared stage has no receipt; fence prior owner before retry")

type CollectionHead struct {
	Key                jsonprofile.RecordKey `json:"key"`
	Revision           int64                 `json:"revision"`
	PayloadRevision    int64                 `json:"payload_revision"`
	ContentHash        string                `json:"content_hash"`
	ContentBytes       int                   `json:"content_bytes"`
	Deleted            bool                  `json:"deleted"`
	ProjectionComplete *bool                 `json:"-"`
}

type collectionDecision struct {
	KeyHash          string `json:"key_hash"`
	PreviousRevision int64  `json:"previous_revision"`
	PayloadRevision  int64  `json:"payload_revision"`
	Physical         bool   `json:"physical"`
}

type collectionAdmission struct {
	Generation int64
	Decisions  []collectionDecision
	Receipt    *CollectionWriteReceipt
}

type CollectionWriteReceipt struct {
	Operation       string            `json:"operation"`
	Generation      int64             `json:"generation"`
	PhysicalChanges int               `json:"physical_changes"`
	LogicalKeys     int               `json:"logical_keys"`
	Source          RoutedPublication `json:"source"`
}

func recordKeyHash(key jsonprofile.RecordKey) (string, error) {
	encoded, err := key.Encoding()
	if err != nil {
		return "", err
	}
	return routeHash(encoded), nil
}

func mutationContent(m CollectionMutation) (string, int) {
	if m.Delete {
		return "", 0
	}
	return routeHash(m.Body), len(m.Body)
}

func decideCollectionMutation(m CollectionMutation, old *CollectionHead) (collectionDecision, error) {
	hash, err := recordKeyHash(m.key())
	if err != nil {
		return collectionDecision{}, err
	}
	d := collectionDecision{KeyHash: hash}
	content, n := mutationContent(m)
	if old != nil {
		if old.Key != m.key() {
			return d, ErrCollectionAdmission
		}
		d.PreviousRevision = old.Revision
		d.PayloadRevision = old.PayloadRevision
		if m.Revision < old.Revision {
			return d, ErrCollectionRevision
		}
		same := old.Deleted == m.Delete && old.ContentHash == content && old.ContentBytes == n
		if m.Revision == old.Revision && !same {
			return d, ErrCollectionRevision
		}
		d.Physical = !same
	} else {
		d.Physical = !m.Delete
	}
	if m.Delete {
		d.PayloadRevision = 0
	} else if d.Physical {
		d.PayloadRevision = m.Revision
	}
	return d, nil
}

type headQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func loadCollectionHeads(ctx context.Context, q headQueryer, ns string, ms []CollectionMutation) (map[string]CollectionHead, error) {
	out := map[string]CollectionHead{}
	for start := 0; start < len(ms); start += 64 {
		var hashes []string
		for _, m := range ms[start:min(start+64, len(ms))] {
			h, err := recordKeyHash(m.key())
			if err != nil {
				return nil, err
			}
			hashes = append(hashes, h)
		}
		rows, err := q.QueryContext(ctx, `SELECT key_hash,tenant,collection,record_id,revision,payload_revision,content_hash,content_bytes,deleted,projection_complete FROM qualification.file_collection_heads WHERE namespace=$1 AND key_hash=ANY($2::text[])`, ns, hashes)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var hash string
			var head CollectionHead
			err = rows.Scan(&hash, &head.Key.TenantID, &head.Key.CollectionID, &head.Key.RecordID, &head.Revision, &head.PayloadRevision, &head.ContentHash, &head.ContentBytes, &head.Deleted, &head.ProjectionComplete)
			if err != nil {
				break
			}
			out[hash] = head
		}
		if err == nil {
			err = rows.Err()
		}
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (p *Plane) admitCollection(ctx context.Context, plan CollectionPlan, epoch int64) (*collectionAdmission, error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	ms, err := plan.mutations()
	if err != nil {
		return nil, err
	}
	if err = p.checkCollections(ctx, plan.Namespace, ms); err != nil {
		return nil, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var owner, generation int64
	var active sql.NullString
	var raw, items string
	err = tx.QueryRowContext(ctx, `SELECT d.epoch,d.active_op,d.raw_location,d.items_location,a.generation FROM qualification.file_domains d JOIN qualification.file_collection_authority a USING(namespace) WHERE namespace=$1 FOR UPDATE OF d`, plan.Namespace).Scan(&owner, &active, &raw, &items, &generation)
	if err != nil {
		return nil, err
	}
	a := new(collectionAdmission)
	private, err := authorizeMigrationWrite(ctx, tx, plan)
	if err != nil {
		return nil, err
	}
	if !private {
		err = checkQueryOwnership(ctx, tx, plan.Namespace, ms)
	}
	if err != nil {
		return nil, err
	}
	var savedDigest string
	var decisions, receipt []byte
	err = tx.QueryRowContext(ctx, `SELECT digest,base_generation,decisions,receipt FROM qualification.file_collection_admissions WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation).Scan(&savedDigest, &a.Generation, &decisions, &receipt)
	if err == nil {
		if savedDigest != digest {
			return nil, ErrCollectionAdmission
		}
		if err = json.Unmarshal(decisions, &a.Decisions); err != nil {
			return nil, err
		}
		if receipt != nil {
			a.Receipt = new(CollectionWriteReceipt)
			if err = json.Unmarshal(receipt, a.Receipt); err != nil {
				return nil, err
			}
			return a, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if owner != epoch || raw != plan.Base["raw"] || items != plan.Base["items"] || (active.Valid && active.String != plan.Operation) {
		return nil, ErrCollectionAdmission
	}
	if decisions != nil {
		if a.Generation != generation {
			return nil, ErrCollectionAdmission
		}
		return a, nil
	}
	// Preflight is only a hint. A new statement after the domain lock fences
	// racing reservations. Previously admitted operations must be allowed to
	// finish when maintenance closes admission to drain toward publication.
	if err = checkIngestReservation(ctx, tx, plan.Namespace, ms); err != nil {
		return nil, err
	}
	var used bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1 AND operation=$2)`, plan.Namespace, plan.Operation).Scan(&used); err != nil {
		return nil, err
	}
	if used {
		return nil, ErrCollectionAdmission
	}
	a.Generation = generation
	heads, err := loadCollectionHeads(ctx, tx, plan.Namespace, ms)
	if err != nil {
		return nil, err
	}
	for _, m := range ms {
		hash, _ := recordKeyHash(m.key())
		var old *CollectionHead
		if head, ok := heads[hash]; ok {
			old = &head
		}
		d, e := decideCollectionMutation(m, old)
		if e != nil {
			return nil, e
		}
		a.Decisions = append(a.Decisions, d)
	}
	decisions, err = json.Marshal(a.Decisions)
	if err != nil {
		return nil, err
	}
	if len(decisions) > 2<<20 {
		return nil, errors.New("admission decision byte budget")
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_collection_admissions(namespace,operation,digest,base_generation,decisions) VALUES($1,$2,$3,$4,$5)`, plan.Namespace, plan.Operation, digest, generation, decisions)
	if err != nil {
		return nil, err
	}
	return a, tx.Commit()
}

func (a *collectionAdmission) physical(plan CollectionPlan) (CollectionPlan, error) {
	ms, err := plan.mutations()
	if err != nil {
		return plan, err
	}
	if len(ms) != len(a.Decisions) {
		return plan, ErrCollectionAdmission
	}
	plan.Mutations = nil
	for i, m := range ms {
		hash, _ := recordKeyHash(m.key())
		if hash != a.Decisions[i].KeyHash {
			return plan, ErrCollectionAdmission
		}
		if a.Decisions[i].Physical {
			plan.Mutations = append(plan.Mutations, m)
		}
	}
	return plan, nil
}

// Called only under the shared domain publication lock. Both metadata-only and
// physical publication update heads, admission generation and receipt atomically.
func finishCollectionAdmission(ctx context.Context, tx *sql.Tx, plan CollectionPlan, a *collectionAdmission) (*CollectionWriteReceipt, error) {
	if _, err := authorizeMigrationWrite(ctx, tx, plan); err != nil {
		return nil, err
	}
	var generation int64
	if err := tx.QueryRowContext(ctx, `SELECT generation FROM qualification.file_collection_authority WHERE namespace=$1`, plan.Namespace).Scan(&generation); err != nil {
		return nil, err
	}
	if generation != a.Generation {
		return nil, ErrCollectionAdmission
	}
	ms, err := plan.mutations()
	if err != nil {
		return nil, err
	}
	physical, err := a.physical(plan)
	if err != nil {
		return nil, err
	}
	// Fixed-size metadata batches; no full-table parent search or raw payload mirror.
	if err = finishProjectionCoverage(ctx, tx, plan, physical); err != nil {
		return nil, err
	}
	for start := 0; start < len(ms); start += 64 {
		var hashes, tenants, collections, ids, contents []string
		var revisions, payloads, previous []int64
		var sizes []int32
		var deleted []bool
		for i := start; i < min(start+64, len(ms)); i++ {
			m, d := ms[i], a.Decisions[i]
			content, size := mutationContent(m)
			hashes = append(hashes, d.KeyHash)
			tenants = append(tenants, m.Tenant)
			collections = append(collections, m.Collection)
			ids = append(ids, m.ID)
			contents = append(contents, content)
			revisions = append(revisions, m.Revision)
			payloads = append(payloads, d.PayloadRevision)
			previous = append(previous, d.PreviousRevision)
			sizes = append(sizes, int32(size))
			deleted = append(deleted, m.Delete)
		}
		res, e := tx.ExecContext(ctx, `WITH input AS (SELECT * FROM unnest($2::text[],$3::text[],$4::text[],$5::text[],$6::bigint[],$7::bigint[],$8::text[],$9::integer[],$10::boolean[],$11::bigint[]) v(h,t,c,i,r,p,ch,n,d,prev))
 INSERT INTO qualification.file_collection_heads(namespace,key_hash,tenant,collection,record_id,revision,payload_revision,content_hash,content_bytes,deleted)
 SELECT $1,h,t,c,i,r,p,ch,n,d FROM input
 ON CONFLICT(namespace,key_hash) DO UPDATE SET revision=excluded.revision,payload_revision=excluded.payload_revision,content_hash=excluded.content_hash,content_bytes=excluded.content_bytes,deleted=excluded.deleted
 WHERE file_collection_heads.tenant=excluded.tenant AND file_collection_heads.collection=excluded.collection AND file_collection_heads.record_id=excluded.record_id
 AND file_collection_heads.revision=(SELECT prev FROM input WHERE h=excluded.key_hash)`, plan.Namespace, hashes, tenants, collections, ids, revisions, payloads, contents, sizes, deleted, previous)
		if e != nil {
			return nil, e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return nil, e
		}
		if n != int64(len(hashes)) {
			return nil, ErrCollectionAdmission
		}
	}
	if err = finishProjectionHeads(ctx, tx, plan); err != nil {
		return nil, err
	}
	r := &CollectionWriteReceipt{Operation: plan.Operation, Generation: a.Generation + 1, PhysicalChanges: len(physical.Mutations), LogicalKeys: len(ms)}
	err = tx.QueryRowContext(ctx, `UPDATE qualification.file_collection_authority SET generation=generation+1 WHERE namespace=$1 AND generation=$2 RETURNING generation`, plan.Namespace, a.Generation).Scan(&r.Generation)
	if err != nil {
		return nil, err
	}
	err = tx.QueryRowContext(ctx, `SELECT d.raw_location,d.items_location,coalesce(d.raw_snapshot,0),coalesce(d.items_snapshot,0),r.version FROM qualification.file_domains d JOIN qualification.file_routing_domains r USING(namespace) WHERE namespace=$1`, plan.Namespace).Scan(&r.Source.RawLocation, &r.Source.ItemsLocation, &r.Source.RawSnapshot, &r.Source.ItemsSnapshot, &r.Source.RouteVersion)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_collection_admissions SET receipt=$3 WHERE namespace=$1 AND operation=$2 AND receipt IS NULL`, plan.Namespace, plan.Operation, data)
	if err = maintenanceOneRow(res, err); err != nil {
		return nil, err
	}
	if len(physical.Mutations) > 0 {
		if err = enqueueCollectionProfiles(ctx, tx, physical); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (p *Plane) publishCollectionNoop(ctx context.Context, plan CollectionPlan, a *collectionAdmission, epoch int64) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var owner int64
	var active sql.NullString
	var raw, items string
	err = tx.QueryRowContext(ctx, `SELECT epoch,active_op,raw_location,items_location FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, plan.Namespace).Scan(&owner, &active, &raw, &items)
	if err != nil {
		return err
	}
	if owner != epoch || active.Valid || raw != plan.Base["raw"] || items != plan.Base["items"] {
		return ErrCollectionAdmission
	}
	if _, err = finishCollectionAdmission(ctx, tx, plan, a); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *Plane) RecoverCollectionWrite(ctx context.Context, plan CollectionPlan) (*CollectionWriteReceipt, error) {
	digest, err := plan.digest()
	if err != nil {
		return nil, err
	}
	var saved string
	var data []byte
	err = p.DB.QueryRowContext(ctx, `SELECT digest,receipt FROM qualification.file_collection_admissions WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation).Scan(&saved, &data)
	if err != nil {
		return nil, err
	}
	if saved != digest {
		return nil, ErrCollectionAdmission
	}
	if data == nil {
		return nil, sql.ErrNoRows
	}
	r := new(CollectionWriteReceipt)
	if err = json.Unmarshal(data, r); err != nil {
		return nil, err
	}
	return r, nil
}

// Convenience coordinator for the candidate. An uncertain prepared stage is not
// blindly retried under the same owner: first fence that owner with Claim, then
// reconcile its exact receipt. No operation automatically rebases its input.
func (p *Plane) WriteCollection(ctx context.Context, plan CollectionPlan, epoch int64) (*CollectionWriteReceipt, error) {
	return p.writeCollectionMeasured(ctx, plan, epoch, nil)
}

// Qualification-only wall-time observation. No extra SQL, payload logging or
// scheduling input; the public write path supplies a nil observer.
func (p *Plane) writeCollectionMeasured(ctx context.Context, plan CollectionPlan, epoch int64, measured func(string, time.Duration)) (*CollectionWriteReceipt, error) {
	h := profileHooks{StageMeasured: measured}
	defer h.stage("write_total")()
	done := h.stage("admission_budget")
	err := p.ingestWriteBudget(ctx, plan)
	done()
	if err != nil {
		return nil, err
	}
	done = h.stage("admission")
	a, err := p.admitCollection(ctx, plan, epoch)
	done()
	if err != nil {
		return nil, err
	}
	if a.Receipt != nil {
		return a.Receipt, nil
	}
	physical, err := a.physical(plan)
	if err != nil {
		return nil, err
	}
	if len(physical.Mutations) > 0 {
		for _, stage := range []string{"raw", "items"} {
			done = h.stage(stage + "_recover")
			_, e := p.RecoverCollection(ctx, plan, stage)
			done()
			if e == nil {
				continue
			}
			if !errors.Is(e, sql.ErrNoRows) {
				return nil, e
			}
			var intentEpoch int64
			e = p.DB.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_intents WHERE namespace=$1 AND operation=$2 AND stage=$3`, plan.Namespace, plan.Operation, stage).Scan(&intentEpoch)
			if e == nil && intentEpoch >= epoch {
				return nil, ErrCollectionReconcile
			}
			if e != nil && !errors.Is(e, sql.ErrNoRows) {
				return nil, e
			}
			done = h.stage(stage + "_prepare")
			prepared, e := p.PrepareCollection(ctx, plan, stage, epoch)
			done()
			if e != nil {
				return nil, e
			}
			done = h.stage(stage + "_commit")
			_, e = prepared.Tx.Commit(ctx)
			prepared.DB.Close()
			done()
			if e != nil {
				return nil, e
			}
		}
	}
	done = h.stage("publish")
	err = p.PublishCollection(ctx, plan, epoch)
	done()
	if err != nil {
		return nil, err
	}
	defer h.stage("receipt")()
	return p.RecoverCollectionWrite(ctx, plan)
}

func (p *Plane) ReadCollectionHead(ctx context.Context, ns string, key jsonprofile.RecordKey) (*CollectionHead, error) {
	if !namespacePattern.MatchString(ns) {
		return nil, ErrCollectionAdmission
	}
	hash, err := recordKeyHash(key)
	if err != nil {
		return nil, err
	}
	var generation int64
	if err = p.DB.QueryRowContext(ctx, `SELECT generation FROM qualification.file_collection_authority WHERE namespace=$1`, ns).Scan(&generation); err != nil {
		return nil, err
	}
	heads, err := loadCollectionHeads(ctx, p.DB, ns, []CollectionMutation{{Tenant: key.TenantID, Collection: key.CollectionID, ID: key.RecordID}})
	if err != nil {
		return nil, err
	}
	h, ok := heads[hash]
	if !ok {
		return nil, nil
	}
	if h.Key != key {
		return nil, fmt.Errorf("head hash collision: %w", ErrCollectionAdmission)
	}
	return &h, nil
}
