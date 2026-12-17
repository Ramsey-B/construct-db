package fileplane

// Exact coverage is maintained by the same publication transaction as raw/items
// and logical heads. Fresh enrollment only; old domains retain scan validation.
// Current counters are bounded by definitions, and historical evidence lives only
// on bounded reader pins, not in an indefinitely growing snapshot-proof table.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"jsonstorage/internal/jsonprofile"
)

const projectionCoverageSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_projection_coverage_domains (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 generation BIGINT NOT NULL DEFAULT 1 CHECK(generation>0)
);
ALTER TABLE qualification.file_projection_coverage_domains ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 1;
CREATE TABLE IF NOT EXISTS qualification.file_projection_coverage (
 namespace TEXT NOT NULL REFERENCES qualification.file_projection_coverage_domains,
 tenant TEXT NOT NULL, collection TEXT NOT NULL, fingerprint TEXT NOT NULL,
 live BIGINT NOT NULL DEFAULT 0 CHECK(live>=0),
 incomplete BIGINT NOT NULL DEFAULT 0 CHECK(incomplete>=0 AND incomplete<=live),
 PRIMARY KEY(namespace,tenant,collection)
);
ALTER TABLE qualification.file_collection_heads ADD COLUMN IF NOT EXISTS projection_complete BOOLEAN;
CREATE TABLE IF NOT EXISTS qualification.file_projection_outcomes (
 namespace TEXT NOT NULL, operation TEXT NOT NULL, digest TEXT NOT NULL, outcomes BYTEA NOT NULL,
 PRIMARY KEY(namespace,operation),
 FOREIGN KEY(namespace,operation) REFERENCES qualification.file_collection_admissions
);
CREATE OR REPLACE FUNCTION qualification.file_projection_generation_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE covered BIGINT;
BEGIN
 SELECT generation INTO covered FROM qualification.file_projection_coverage_domains WHERE namespace=NEW.namespace;
 IF FOUND AND covered<>NEW.generation THEN
  RAISE EXCEPTION 'projection coverage publication generation mismatch';
 END IF;
 RETURN NEW;
END $$;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='qualification.file_collection_authority'::regclass AND tgname='file_projection_generation') THEN
 CREATE TRIGGER file_projection_generation BEFORE UPDATE OF generation ON qualification.file_collection_authority
 FOR EACH ROW EXECUTE FUNCTION qualification.file_projection_generation_guard();
 END IF;
END $$;`

type projectionOutcome struct {
	KeyHash     string `json:"key"`
	Fingerprint string `json:"definition"`
	Complete    bool   `json:"complete"`
	Deleted     bool   `json:"deleted"`
}

type ProjectionCoverage struct {
	Tenant      string `json:"tenant"`
	Collection  string `json:"collection"`
	Fingerprint string `json:"definition"`
	Live        int64  `json:"live"`
	Incomplete  int64  `json:"incomplete"`
}

func (c ProjectionCoverage) valid() bool {
	return (jsonprofile.Collection{TenantID: c.Tenant, CollectionID: c.Collection}).Validate() == nil && len(c.Fingerprint) == 64 && c.Live >= 0 && c.Incomplete >= 0 && c.Incomplete <= c.Live
}

func verifyProjectionProof(saved []byte, expected []ProjectionCoverage) error {
	var got []ProjectionCoverage
	if len(saved) > 32768 || json.Unmarshal(saved, &got) != nil || len(got) != 2 || len(expected) != 2 {
		return ErrRelational
	}
	for i, c := range got {
		if !c.valid() || c.Incomplete != 0 || c != expected[i] {
			return ErrRelational
		}
	}
	return nil
}

// These outcomes are extracted from the ACTUAL rows being committed, including
// operation-wide budget exhaustion. Re-parsing each record at publication with
// a fresh budget would incorrectly label overflow markers complete.
func (p *Plane) stageProjectionOutcomes(ctx context.Context, plan CollectionPlan, epoch int64, outcomes []projectionOutcome) error {
	if len(outcomes) > 4096 {
		return ErrRelational
	}
	digest, err := plan.digest()
	if err != nil {
		return err
	}
	b, err := json.Marshal(outcomes)
	if err != nil {
		return err
	}
	if len(b) > 2<<20 {
		return ErrRelational
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT d.epoch=$3 AND d.active_op=$2 AND i.epoch=$3 AND i.digest=$4 FROM qualification.file_domains d JOIN qualification.file_intents i ON i.namespace=d.namespace AND i.operation=$2 AND i.stage='items' WHERE d.namespace=$1 FOR UPDATE OF d`, plan.Namespace, plan.Operation, epoch, digest).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrCollectionAdmission
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_projection_outcomes VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, plan.Namespace, plan.Operation, digest, b)
	if err != nil {
		return err
	}
	var savedDigest string
	var saved []byte
	err = tx.QueryRowContext(ctx, `SELECT digest,outcomes FROM qualification.file_projection_outcomes WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation).Scan(&savedDigest, &saved)
	if err != nil {
		return err
	}
	if savedDigest != digest || string(saved) != string(b) {
		return ErrCollectionAdmission
	}
	return tx.Commit()
}

// Called BEFORE updating heads, under the shared domain publication lock. The
// staged items receipt is already verified by publishDigestExtra. A retry with a
// committed collection receipt never applies these deltas twice.
func finishProjectionCoverage(ctx context.Context, tx *sql.Tx, plan CollectionPlan, physical CollectionPlan) error {
	var enrolled bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_projection_coverage_domains WHERE namespace=$1)`, plan.Namespace).Scan(&enrolled); err != nil {
		return err
	}
	if !enrolled {
		return nil
	}
	// Also fences older publishers that know the selected-column layout but do
	// not maintain coverage: the authority-generation trigger rejects them.
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_projection_coverage_domains c SET generation=a.generation+1 FROM qualification.file_collection_authority a WHERE c.namespace=$1 AND a.namespace=c.namespace AND c.generation=a.generation`, plan.Namespace)
	if err = maintenanceOneRow(res, err); err != nil {
		return err
	}
	if len(physical.Mutations) == 0 {
		return nil
	}
	var digest string
	var b []byte
	if err := tx.QueryRowContext(ctx, `SELECT digest,outcomes FROM qualification.file_projection_outcomes WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation).Scan(&digest, &b); err != nil {
		return err
	}
	expected, err := plan.digest()
	if err != nil {
		return err
	}
	if digest != expected || len(b) > 2<<20 {
		return ErrCollectionAdmission
	}
	var outcomes []projectionOutcome
	if json.Unmarshal(b, &outcomes) != nil || len(outcomes) != len(physical.Mutations) {
		return ErrCollectionAdmission
	}
	heads, err := loadCollectionHeads(ctx, tx, plan.Namespace, physical.Mutations)
	if err != nil {
		return err
	}
	type delta struct {
		proof     ProjectionCoverage
		live, bad int64
	}
	deltas := map[jsonprofile.Collection]*delta{}
	rows, err := tx.QueryContext(ctx, `SELECT tenant,collection,fingerprint,live,incomplete FROM qualification.file_projection_coverage WHERE namespace=$1 LIMIT 33`, plan.Namespace)
	if err != nil {
		return err
	}
	for rows.Next() {
		d := &delta{}
		if err = rows.Scan(&d.proof.Tenant, &d.proof.Collection, &d.proof.Fingerprint, &d.proof.Live, &d.proof.Incomplete); err != nil {
			break
		}
		if !d.proof.valid() {
			err = ErrCollectionAdmission
			break
		}
		deltas[jsonprofile.Collection{TenantID: d.proof.Tenant, CollectionID: d.proof.Collection}] = d
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	if len(deltas) > 32 {
		return ErrCollectionAdmission
	}
	for i, o := range outcomes {
		m := physical.Mutations[i]
		hash, _ := recordKeyHash(m.key())
		if o.KeyHash != hash || o.Deleted != m.Delete {
			return ErrCollectionAdmission
		}
		scope := m.key().Collection
		d := deltas[scope]
		if d == nil {
			if o.Fingerprint != "" {
				return ErrCollectionAdmission
			}
			continue
		}
		if o.Fingerprint != d.proof.Fingerprint {
			return ErrCollectionAdmission
		}
		old, exists := heads[hash]
		if exists && !old.Deleted {
			if old.ProjectionComplete == nil {
				return ErrCollectionAdmission
			}
			d.live--
			if !*old.ProjectionComplete {
				d.bad--
			}
		}
		if !o.Deleted {
			d.live++
			if !o.Complete {
				d.bad++
			}
		}
	}
	if len(deltas) > 32 {
		return ErrCollectionAdmission
	}
	for _, d := range deltas {
		if d.live == 0 && d.bad == 0 {
			continue
		}
		res, err := tx.ExecContext(ctx, `UPDATE qualification.file_projection_coverage SET live=live+$4,incomplete=incomplete+$5 WHERE namespace=$1 AND tenant=$2 AND collection=$3 AND fingerprint=$6`, plan.Namespace, d.proof.Tenant, d.proof.Collection, d.live, d.bad, d.proof.Fingerprint)
		if err = maintenanceOneRow(res, err); err != nil {
			return err
		}
	}
	return nil
}

// Called after head replacement in the SAME transaction. No extra per-record
// index/payload mirror: one nullable completeness bit on existing authority heads.
func finishProjectionHeads(ctx context.Context, tx *sql.Tx, plan CollectionPlan) error {
	var b []byte
	err := tx.QueryRowContext(ctx, `SELECT outcomes FROM qualification.file_projection_outcomes WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var outcomes []projectionOutcome
	if len(b) > 2<<20 || json.Unmarshal(b, &outcomes) != nil || len(outcomes) > 4096 {
		return ErrCollectionAdmission
	}
	for start := 0; start < len(outcomes); start += 64 {
		var hashes []string
		var complete []bool
		for _, o := range outcomes[start:min(start+64, len(outcomes))] {
			if o.Fingerprint != "" {
				hashes = append(hashes, o.KeyHash)
				complete = append(complete, o.Complete)
			}
		}
		if len(hashes) == 0 {
			continue
		}
		res, e := tx.ExecContext(ctx, `UPDATE qualification.file_collection_heads h SET projection_complete=v.complete FROM unnest($2::text[],$3::boolean[]) v(key,complete) WHERE h.namespace=$1 AND h.key_hash=v.key`, plan.Namespace, hashes, complete)
		if e != nil {
			return e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return e
		}
		if n != int64(len(hashes)) {
			return ErrCollectionAdmission
		}
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM qualification.file_projection_outcomes WHERE namespace=$1 AND operation=$2`, plan.Namespace, plan.Operation)
	return err
}

// Captured under the SAME lock/transaction as reader snapshot insertion. A
// rebuild/split does not change logical completeness; new writes change counters
// atomically. Historical readers retain their own copy until pin release.
func pinProjectionCoverage(ctx context.Context, tx *sql.Tx, ns, reader, tenant string, relation CollectionRelation) ([]ProjectionCoverage, error) {
	var enrolled bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_projection_coverage_domains WHERE namespace=$1)`, ns).Scan(&enrolled); err != nil {
		return nil, err
	}
	if !enrolled {
		return nil, nil
	}
	var current bool
	if err := tx.QueryRowContext(ctx, `SELECT c.generation=a.generation FROM qualification.file_projection_coverage_domains c JOIN qualification.file_collection_authority a USING(namespace) WHERE namespace=$1`, ns).Scan(&current); err != nil {
		return nil, err
	}
	if !current {
		return nil, ErrRelational
	}
	var proofs []ProjectionCoverage
	for _, col := range []string{relation.Left, relation.Right} {
		c := ProjectionCoverage{Tenant: tenant, Collection: col}
		err := tx.QueryRowContext(ctx, `SELECT fingerprint,live,incomplete FROM qualification.file_projection_coverage WHERE namespace=$1 AND tenant=$2 AND collection=$3`, ns, tenant, col).Scan(&c.Fingerprint, &c.Live, &c.Incomplete)
		if err != nil {
			return nil, fmt.Errorf("projection coverage unavailable: %w", err)
		}
		if !c.valid() {
			return nil, ErrRelational
		}
		proofs = append(proofs, c)
	}
	b, _ := json.Marshal(proofs)
	res, err := tx.ExecContext(ctx, `UPDATE qualification.file_reader_pins SET projection_coverage=$3 WHERE namespace=$1 AND reader=$2`, ns, reader, b)
	if err = maintenanceOneRow(res, err); err != nil {
		return nil, err
	}
	return proofs, nil
}
