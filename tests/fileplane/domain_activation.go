package fileplane

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"jsonstorage/internal/jsonprofile"
)

var ErrMigrationNotReady = errors.New("migration activation evidence not ready")

// A durable receipt describes the switch, not the latest ownership map (which
// may change again). Retrying activation returns this same receipt.
type DomainActivation struct {
	Migration string        `json:"migration"`
	Previous  string        `json:"previous_ownership"`
	Ownership string        `json:"ownership"`
	Domains   []QueryDomain `json:"domains"`
}

// ActivateDomainMigration performs no object reads or head scans under the
// publication locks. The copy cursor plus transactional dirty queue establish
// traversal completeness; every batch already verified exact target heads.
// Coverage counters and ready catalog roots establish query-metadata readiness.
// Parent files and all reader pins are deliberately left intact.
func (p *Plane) ActivateDomainMigration(ctx context.Context, id string) (*DomainActivation, error) {
	return p.activateDomainMigration(ctx, id, nil)
}

func (p *Plane) activateDomainMigration(ctx context.Context, id string, locked func() error) (*DomainActivation, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	j, err := p.readMigration(ctx, id)
	if err != nil {
		return nil, err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	locks := []string{j.Source, j.Targets[0].Namespace, j.Targets[1].Namespace}
	sort.Strings(locks)
	for _, ns := range locks {
		var epoch int64
		if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, ns).Scan(&epoch); err != nil {
			return nil, err
		}
	}
	var current string
	if err = tx.QueryRowContext(ctx, `SELECT ownership FROM qualification.file_query_spaces WHERE space=$1 AND tenant=$2 FOR UPDATE`, j.Space, j.Tenant).Scan(&current); err != nil {
		return nil, err
	}
	var phase, ownership string
	var pending, dirty, reading bool
	var targets, saved []byte
	if err = tx.QueryRowContext(ctx, `SELECT phase,ownership,targets,pending IS NOT NULL,read_statement<>'',EXISTS(SELECT 1 FROM qualification.file_domain_migration_dirty WHERE migration=j.id),activation FROM qualification.file_domain_migrations j WHERE id=$1 FOR UPDATE`, id).Scan(&phase, &ownership, &targets, &pending, &reading, &dirty, &saved); err != nil {
		return nil, err
	}
	var ds []QueryDomain
	if json.Unmarshal(targets, &ds) != nil || len(ds) != 2 || ds[0] != j.Targets[0] || ds[1] != j.Targets[1] || ownership != j.Ownership {
		return nil, ErrMigration
	}
	if phase == "activated" {
		var receipt DomainActivation
		if json.Unmarshal(saved, &receipt) != nil || receipt.Migration != id || receipt.Previous != ownership {
			return nil, ErrMigration
		}
		return &receipt, nil
	}
	if phase != "catching_up" || pending || reading || dirty || j.Compaction != nil {
		return nil, ErrMigrationNotReady
	}
	if current != ownership {
		return nil, ErrMigration
	}
	mapBefore, digest, err := readQueryDomains(ctx, tx, j.Space, j.Tenant)
	if err != nil || digest != current {
		return nil, ErrMigration
	}
	var next []QueryDomain
	var parent QueryDomain
	for _, d := range mapBefore {
		if d.Namespace == j.Source {
			parent = d
		} else {
			next = append(next, d)
		}
	}
	if _, err = migrationTargets(parent, ds); err != nil {
		return nil, err
	}
	next, err = validateQueryDomains(append(next, ds...))
	if err != nil {
		return nil, err
	}
	for _, ns := range locks {
		var busy bool
		if err = tx.QueryRowContext(ctx, `SELECT active_op IS NOT NULL OR EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1 AND receipt IS NULL) OR EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1 AND NOT closed) FROM qualification.file_domains WHERE namespace=$1`, ns).Scan(&busy); err != nil {
			return nil, err
		}
		if busy {
			return nil, ErrMigrationNotReady
		}
		var published bool
		if err = tx.QueryRowContext(ctx, `SELECT raw_snapshot IS NOT NULL AND items_snapshot IS NOT NULL FROM qualification.file_domains WHERE namespace=$1`, ns).Scan(&published); err != nil {
			return nil, err
		}
		if !published {
			return nil, fmt.Errorf("%w: empty physical domain has no published pair", ErrMigrationNotReady)
		}
	}
	proofs := map[string]map[string]ProjectionCoverage{}
	for _, ns := range locks {
		proofs[ns], err = migrationActivationCoverage(ctx, tx, ns, j.Tenant, ns != j.Source)
		if err != nil {
			return nil, err
		}
	}
	for collection, source := range proofs[j.Source] {
		left, lok := proofs[ds[0].Namespace][collection]
		right, rok := proofs[ds[1].Namespace][collection]
		if !lok || !rok || left.Fingerprint != source.Fingerprint || right.Fingerprint != source.Fingerprint || left.Live > source.Live || right.Live != source.Live-left.Live {
			return nil, ErrMigrationNotReady
		}
	}
	for _, d := range ds {
		if len(proofs[d.Namespace]) != len(proofs[j.Source]) {
			return nil, ErrMigrationNotReady
		}
		var claimed bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_query_claims c JOIN qualification.file_domain_migration_targets t USING(namespace) WHERE c.namespace=$1 AND c.space=$2 AND c.lower_key=$3 AND c.upper_key=$4 AND t.migration=$5 AND t.operation='' AND t.digest='') AND NOT EXISTS(SELECT 1 FROM qualification.file_query_members WHERE namespace=$1)`, d.Namespace, j.Space, d.Lower, d.Upper, id).Scan(&claimed); err != nil {
			return nil, err
		}
		if !claimed {
			return nil, ErrMigration
		}
	}
	if locked != nil {
		if err = locked(); err != nil {
			return nil, err
		}
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_query_members WHERE space=$1 AND namespace=$2`, j.Space, j.Source); err != nil {
		return nil, err
	}
	for _, d := range ds {
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_members VALUES($1,$2,$3,$4)`, j.Space, d.Namespace, d.Lower, d.Upper); err != nil {
			return nil, err
		}
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domains SET epoch=epoch+1 WHERE namespace=ANY($1::text[])`, locks); err != nil {
		return nil, err
	}
	receipt := &DomainActivation{Migration: id, Previous: current, Ownership: catalogHash(mustQueryDomains(next)), Domains: next}
	encoded, _ := json.Marshal(receipt)
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_query_spaces SET ownership=$2 WHERE space=$1`, j.Space, receipt.Ownership); err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE qualification.file_domain_migrations SET phase='activated',activation=$2,worker_epoch=worker_epoch+1 WHERE id=$1`, id, encoded); err != nil {
		return nil, err
	}
	return receipt, tx.Commit()
}

// Only called inside fresh-target enrollment, after proving no previous writes.
func seedMigrationEmptyCatalog(ctx context.Context, tx *sql.Tx, ns, tenant, collection string) error {
	prof, err := jsonprofile.New(jsonprofile.Source{Collection: jsonprofile.Collection{TenantID: tenant, CollectionID: collection}, Slice: "catalog:", Snapshot: "fresh-migration-target"}, catalogLimits())
	if err != nil {
		return err
	}
	evidence, err := prof.Evidence("")
	if err != nil {
		return err
	}
	private, err := evidence.EncodePrivate()
	if err != nil {
		return err
	}
	public, err := json.Marshal(evidence.Summary())
	if err != nil {
		return err
	}
	key, tenantKey := catalogHash(tenant, collection), catalogHash(tenant)
	if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_collections VALUES($1,$2,$3,$4,$5)`, ns, key, tenantKey, tenant, collection); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_catalog_nodes(namespace,collection_key,tenant_key,prefix,status,summary,merge_state,string_ranges) VALUES($1,$2,$3,'','ready',$4,$5,'[]')`, ns, key, tenantKey, public, private)
	return err
}

// At most 32 definitions and roots per domain. No count(*) over record heads,
// admissions, intents or catalog leaves. Publishers use the held domain lock;
// catalog publication is generation-fenced against those same invalidations.
func migrationActivationCoverage(ctx context.Context, tx *sql.Tx, ns, tenant string, catalog bool) (map[string]ProjectionCoverage, error) {
	var ready bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_projection_coverage_domains c JOIN qualification.file_collection_authority a USING(namespace) WHERE c.namespace=$1 AND c.generation=a.generation) AND NOT EXISTS(SELECT 1 FROM qualification.file_catalog_splits WHERE namespace=$1)`, ns).Scan(&ready); err != nil {
		return nil, err
	}
	if !ready {
		return nil, ErrMigrationNotReady
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.tenant,c.collection,p.definition,v.fingerprint,v.live,v.incomplete FROM qualification.file_collections c LEFT JOIN qualification.file_string_projections p USING(namespace,tenant,collection) LEFT JOIN qualification.file_projection_coverage v USING(namespace,tenant,collection) WHERE c.namespace=$1 ORDER BY c.tenant,c.collection LIMIT 33`, ns)
	if err != nil {
		return nil, err
	}
	proofs := map[string]ProjectionCoverage{}
	for rows.Next() {
		var v ProjectionCoverage
		var definition []byte
		var d StringProjection
		if err = rows.Scan(&v.Tenant, &v.Collection, &definition, &v.Fingerprint, &v.Live, &v.Incomplete); err != nil {
			break
		}
		if !v.valid() || v.Tenant != tenant || v.Incomplete != 0 || json.Unmarshal(definition, &d) != nil || d.validate() != nil || d.Scope != (jsonprofile.Collection{TenantID: tenant, CollectionID: v.Collection}) || d.fingerprint() != v.Fingerprint {
			err = ErrMigrationNotReady
			break
		}
		proofs[v.Collection] = v
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(proofs) == 0 || len(proofs) > 32 {
		return nil, ErrMigrationNotReady
	}
	if catalog {
		for collection, v := range proofs {
			var status string
			var data []byte
			err = tx.QueryRowContext(ctx, `SELECT n.status,CASE WHEN octet_length(n.summary::text)<=1048576 THEN n.summary ELSE NULL END FROM qualification.file_catalog_nodes n JOIN qualification.file_catalog_collections c USING(namespace,collection_key) WHERE n.namespace=$1 AND n.collection_key=$2 AND n.prefix='' AND c.tenant=$3 AND c.collection=$4`, ns, catalogHash(tenant, collection), tenant, collection).Scan(&status, &data)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, fmt.Errorf("%w: missing child catalog root", ErrMigrationNotReady)
			}
			if err != nil {
				return nil, err
			}
			var s jsonprofile.Summary
			if status != "ready" || json.Unmarshal(data, &s) != nil || !s.Complete || s.Version != jsonprofile.Version || s.Limits != catalogLimits() || s.Source.Collection != (jsonprofile.Collection{TenantID: tenant, CollectionID: collection}) || s.RecordsSeen != v.Live || s.RecordsProfiled != v.Live || len(s.Fields) > 64 {
				return nil, fmt.Errorf("%w: child catalog coverage", ErrMigrationNotReady)
			}
		}
	}
	return proofs, nil
}
