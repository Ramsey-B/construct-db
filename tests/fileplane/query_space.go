package fileplane

// Complete ownership maps for a logical tenant. Physical domains have independent
// Iceberg metadata and publication locks. Enrollment is fresh-only; subsequent
// placement changes use the separately verified migration/activation protocol.
import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strings"

	"jsonstorage/internal/jsonprofile"
)

const querySpaceSQL = `
CREATE TABLE IF NOT EXISTS qualification.file_query_spaces (
 space TEXT PRIMARY KEY, tenant TEXT NOT NULL UNIQUE, ownership TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS qualification.file_query_members (
 space TEXT NOT NULL REFERENCES qualification.file_query_spaces,
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 lower_key TEXT NOT NULL, upper_key TEXT NOT NULL,
 UNIQUE(space,lower_key)
);
CREATE INDEX IF NOT EXISTS file_query_member_lookup ON qualification.file_query_members(space,lower_key COLLATE "C");
-- Never forget that a domain was enrolled. Removing it from current membership
-- must not reopen the legacy, unenrolled write path. Claims are immutable.
CREATE TABLE IF NOT EXISTS qualification.file_query_claims (
 namespace TEXT PRIMARY KEY REFERENCES qualification.file_collection_domains,
 space TEXT NOT NULL REFERENCES qualification.file_query_spaces,
 lower_key TEXT NOT NULL, upper_key TEXT NOT NULL
);
INSERT INTO qualification.file_query_claims(namespace,space,lower_key,upper_key)
 SELECT namespace,space,lower_key,upper_key FROM qualification.file_query_members
 ON CONFLICT DO NOTHING;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='qualification.file_query_members'::regclass AND conname='file_query_member_claim') THEN
 ALTER TABLE qualification.file_query_members ADD CONSTRAINT file_query_member_claim
 FOREIGN KEY(namespace) REFERENCES qualification.file_query_claims(namespace);
 END IF;
END $$;
CREATE OR REPLACE FUNCTION qualification.file_query_claim_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'physical ownership claims cannot be changed or removed'; END $$;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='qualification.file_query_claims'::regclass AND tgname='file_query_claim_immutable') THEN
 CREATE TRIGGER file_query_claim_immutable BEFORE UPDATE OR DELETE ON qualification.file_query_claims
 FOR EACH ROW EXECUTE FUNCTION qualification.file_query_claim_guard();
 END IF;
END $$;
CREATE OR REPLACE FUNCTION qualification.file_query_ownership_guard() RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE scope_tenant TEXT; lo TEXT; hi TEXT; current_owner BOOLEAN;
BEGIN
 SELECT s.tenant,c.lower_key,c.upper_key,
  (m.namespace IS NOT NULL AND m.space=c.space AND m.lower_key=c.lower_key AND m.upper_key=c.upper_key)
 INTO scope_tenant,lo,hi,current_owner
 FROM qualification.file_query_claims c JOIN qualification.file_query_spaces s USING(space)
 LEFT JOIN qualification.file_query_members m ON m.namespace=c.namespace
 WHERE c.namespace=NEW.namespace;
 IF FOUND AND ((NOT current_owner AND NOT qualification.file_migration_write_allowed(NEW.namespace)) OR NEW.tenant<>scope_tenant OR NEW.key_hash COLLATE "C" < lo COLLATE "C" OR NEW.key_hash COLLATE "C" >= hi COLLATE "C") THEN
  RAISE EXCEPTION 'record outside physical domain ownership';
 END IF;
 RETURN NEW;
END $$;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_trigger WHERE tgrelid='qualification.file_collection_heads'::regclass AND tgname='file_query_ownership') THEN
 CREATE TRIGGER file_query_ownership BEFORE INSERT OR UPDATE ON qualification.file_collection_heads
 FOR EACH ROW EXECUTE FUNCTION qualification.file_query_ownership_guard();
 END IF;
END $$;`

const querySpaceSources = 64

type QueryDomain struct {
	Namespace string `json:"namespace"`
	Lower     string `json:"lower_key"`
	Upper     string `json:"upper_key"`
}

func validateQueryDomains(in []QueryDomain) ([]QueryDomain, error) {
	if len(in) == 0 || len(in) > querySpaceSources {
		return nil, ErrRelational
	}
	out := append([]QueryDomain(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Lower < out[j].Lower })
	next := strings.Repeat("0", 64)
	seen := map[string]bool{}
	validKey := func(s string) bool { return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == "" }
	for _, d := range out {
		if !namespacePattern.MatchString(d.Namespace) || seen[d.Namespace] || !validKey(d.Lower) || (d.Upper != "g" && !validKey(d.Upper)) || d.Lower != next || d.Upper <= d.Lower {
			return nil, ErrRelational
		}
		seen[d.Namespace] = true
		next = d.Upper
	}
	if next != "g" {
		return nil, ErrRelational
	}
	return out, nil
}

// Enrollment is fresh-only and atomic. It cannot bless existing duplicates or
// partially staged writes. This API is server-owned, not an LLM placement plan.
func (p *Plane) RegisterQuerySpace(ctx context.Context, space, tenant string, domains []QueryDomain) error {
	if (jsonprofile.Collection{TenantID: tenant, CollectionID: space}).Validate() != nil {
		return ErrRelational
	}
	ds, err := validateQueryDomains(domains)
	if err != nil {
		return err
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Namespace order matches every other multi-domain operation.
	locks := append([]QueryDomain(nil), ds...)
	sort.Slice(locks, func(i, j int) bool { return locks[i].Namespace < locks[j].Namespace })
	for _, d := range locks {
		var epoch int64
		if err = tx.QueryRowContext(ctx, `SELECT epoch FROM qualification.file_domains WHERE namespace=$1 FOR UPDATE`, d.Namespace).Scan(&epoch); err != nil {
			return err
		}
		var used bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM qualification.file_intents WHERE namespace=$1) OR EXISTS(SELECT 1 FROM qualification.file_collection_admissions WHERE namespace=$1) OR EXISTS(SELECT 1 FROM qualification.file_collection_heads WHERE namespace=$1)`, d.Namespace).Scan(&used); err != nil {
			return err
		}
		if used {
			return ErrCollectionAdmission
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_spaces VALUES($1,$2,$3)`, space, tenant, catalogHash(mustQueryDomains(ds)))
	if err != nil {
		return err
	}
	for _, d := range ds {
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_claims VALUES($1,$2,$3,$4)`, d.Namespace, space, d.Lower, d.Upper); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO qualification.file_query_members VALUES($1,$2,$3,$4)`, space, d.Namespace, d.Lower, d.Upper); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func mustQueryDomains(ds []QueryDomain) string {
	var b strings.Builder
	for _, d := range ds {
		b.WriteString(d.Namespace + ":" + d.Lower + ":" + d.Upper + ";")
	}
	return b.String()
}

// Point routing is an indexed predecessor lookup, not an all-domain read. A
// caller supplies an opaque record ID; neither this API nor the model parses it.
func (p *Plane) ResolveQueryDomain(ctx context.Context, space string, key jsonprofile.RecordKey) (string, error) {
	h, err := recordKeyHash(key)
	if err != nil {
		return "", err
	}
	var ns, hi string
	err = p.DB.QueryRowContext(ctx, `SELECT m.namespace,m.upper_key FROM qualification.file_query_members m JOIN qualification.file_query_spaces s USING(space) JOIN qualification.file_query_claims c ON c.namespace=m.namespace AND c.space=m.space AND c.lower_key=m.lower_key AND c.upper_key=m.upper_key WHERE s.space=$1 AND s.tenant=$2 AND m.lower_key COLLATE "C"<=$3 COLLATE "C" ORDER BY m.lower_key COLLATE "C" DESC LIMIT 1`, space, key.TenantID, h).Scan(&ns, &hi)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrCollectionAdmission
	}
	if err != nil {
		return "", err
	}
	if h >= hi {
		return "", ErrCollectionAdmission
	}
	return ns, nil
}

func (p *Plane) queryDomains(ctx context.Context, space, tenant string) ([]QueryDomain, string, error) {
	return readQueryDomains(ctx, p.DB, space, tenant)
}

func readQueryDomains(ctx context.Context, q headQueryer, space, tenant string) ([]QueryDomain, string, error) {
	rows, err := q.QueryContext(ctx, `SELECT m.namespace,m.lower_key,m.upper_key,s.ownership FROM qualification.file_query_spaces s JOIN qualification.file_query_members m USING(space) JOIN qualification.file_query_claims c ON c.namespace=m.namespace AND c.space=m.space AND c.lower_key=m.lower_key AND c.upper_key=m.upper_key WHERE s.space=$1 AND s.tenant=$2 ORDER BY m.lower_key COLLATE "C" LIMIT 65`, space, tenant)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	var ds []QueryDomain
	var ownership string
	for rows.Next() {
		var d QueryDomain
		var h string
		if err = rows.Scan(&d.Namespace, &d.Lower, &d.Upper, &h); err != nil {
			return nil, "", err
		}
		if ownership != "" && ownership != h {
			return nil, "", ErrRelational
		}
		ownership = h
		ds = append(ds, d)
	}
	if err = rows.Err(); err != nil {
		return nil, "", err
	}
	ds, err = validateQueryDomains(ds)
	if err != nil || catalogHash(mustQueryDomains(ds)) != ownership {
		return nil, "", ErrRelational
	}
	return ds, ownership, nil
}

func checkQueryOwnership(ctx context.Context, tx *sql.Tx, ns string, ms []CollectionMutation) error {
	var tenant, lo, hi string
	var current bool
	err := tx.QueryRowContext(ctx, `SELECT s.tenant,c.lower_key,c.upper_key,(m.namespace IS NOT NULL AND m.space=c.space AND m.lower_key=c.lower_key AND m.upper_key=c.upper_key) FROM qualification.file_query_claims c JOIN qualification.file_query_spaces s USING(space) LEFT JOIN qualification.file_query_members m ON m.namespace=c.namespace WHERE c.namespace=$1`, ns).Scan(&tenant, &lo, &hi, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !current {
		return ErrCollectionAdmission
	}
	for _, m := range ms {
		h, e := recordKeyHash(m.key())
		if e != nil || m.Tenant != tenant || h < lo || h >= hi {
			return ErrCollectionAdmission
		}
	}
	return nil
}
