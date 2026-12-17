package architecture

// Qualification publisher only: a single owner appends to a frozen validated
// base. No production fencing, rebasing or generation reclamation is implied.
import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

const appendVersionLimit int64 = 16384
const appendByteLimit int64 = 64 << 20
const appendElementLimit int64 = 131072

type appendPublisher struct {
	db       *sql.DB
	c        scaleCatalog
	x        elementIndex
	binding  string
	baseKeys appendBaseLocator
}

// The directory is immutable and complete for the frozen base revision. It is
// the existing point-locator component, not a mutable second commit authority.
type appendBaseLocator interface {
	Resolve(context.Context, string, string, int64, []string) (map[string]int64, error)
}

type appendManifest struct {
	Base, Head, Next, First, Versions, Bytes, Elements int64
}

func (p appendPublisher) fingerprint() string {
	b, _ := json.Marshal(struct {
		Binding, Index, Layout string
		Catalog                scaleCatalog
	}{p.binding, p.x.fingerprint(p.c), "tuple-membership-v1", p.c})
	return records.Hash(b)
}

func (p appendPublisher) create(ctx context.Context) error {
	if p.baseKeys == nil || !p.x.PhysicalIdentity {
		return authority.ErrInvariant
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	base, covered, err := p.x.readCoverage(ctx, tx, p.c, "a")
	if err != nil {
		return err
	}
	if !covered || base != 1 {
		return authority.ErrInvariant
	}
	if err = p.x.validatePlacementIdentity(ctx, tx, p.c, "a"); err != nil {
		return err
	}
	var heads int
	var next, maxKey int64
	if err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(next_key),0) FROM lake.location_head").Scan(&heads, &next); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, "SELECT coalesce(max(location),0) FROM lake.join_events WHERE tenant='a'").Scan(&maxKey); err != nil {
		return err
	}
	if heads != 1 || next <= maxKey || next < 1 {
		return authority.ErrInvariant
	}
	for _, q := range []string{
		"CREATE TABLE lake.append_manifest(tenant VARCHAR,base_revision BIGINT,revision BIGINT,next_key BIGINT,first_key BIGINT,versions BIGINT,bytes BIGINT,elements BIGINT,fingerprint VARCHAR,complete BOOLEAN)",
		"CREATE TABLE lake.append_raw(tenant VARCHAR,id VARCHAR,data VARCHAR,location BIGINT,deleted BOOLEAN,revision BIGINT,base_location BIGINT)",
		"CREATE TABLE lake.append_typed AS SELECT * FROM lake.join_events LIMIT 0",
		"CREATE TABLE lake.append_elements AS SELECT * FROM lake.event_elements LIMIT 0",
		"CREATE TABLE lake.append_batches(tenant VARCHAR,batch_id VARCHAR,digest VARCHAR,revision BIGINT)",
	} {
		if _, err = tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	if err = p.createMembership(ctx, tx); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO lake.append_manifest SELECT 'a',1,1,next_key,next_key,0,0,0,?,true FROM lake.location_head", p.fingerprint())
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (p appendPublisher) manifest(ctx context.Context, tx *sql.Tx) (appendManifest, error) {
	var m appendManifest
	rows, err := tx.QueryContext(ctx, "SELECT base_revision,revision,next_key,first_key,versions,bytes,elements,fingerprint,complete FROM lake.append_manifest WHERE tenant='a'")
	if err != nil {
		return m, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
		var fingerprint string
		var complete bool
		if err = rows.Scan(&m.Base, &m.Head, &m.Next, &m.First, &m.Versions, &m.Bytes, &m.Elements, &fingerprint, &complete); err != nil {
			return m, err
		}
		if n != 1 || !complete || fingerprint != p.fingerprint() || m.Base != 1 || m.Head < m.Base || m.First < 1 || m.Next < m.First || m.Next-m.First != m.Versions || m.Versions < 0 || m.Versions > appendVersionLimit || m.Bytes < 0 || m.Bytes > appendByteLimit || m.Elements < 0 || m.Elements > appendElementLimit {
			return m, authority.ErrInvariant
		}
	}
	if err = rows.Err(); err != nil {
		return m, err
	}
	if n != 1 {
		return m, authority.ErrInvariant
	}
	rows.Close()
	base, covered, err := p.x.readCoverage(ctx, tx, p.c, "a")
	if err != nil {
		return m, err
	}
	if !covered || base != m.Base {
		return m, authority.ErrLocatorUnavailable
	}
	return m, nil
}

// A receipt, raw images/tombstones, typed rows, element rows and visibility
// advance share ONE transaction. Retry identity is caller-supplied, not inferred
// from payload equality. Lost commit acknowledgments must reuse that identity.
func (p appendPublisher) publish(ctx context.Context, batchID string, deltas []selectiveDelta, stop string) (int64, error) {
	if batchID == "" || len(batchID) > 256 || len(deltas) == 0 || len(deltas) > 1024 {
		return 0, authority.ErrInvalid
	}
	if stop != "" && stop != "before_commit" && stop != "after_commit" {
		return 0, authority.ErrInvalid
	}
	seen := map[string]bool{}
	for _, d := range deltas {
		if d.ID == "" || seen[d.ID] || !json.Valid(d.Data) {
			return 0, authority.ErrInvalid
		}
		seen[d.ID] = true
	}
	body, err := json.Marshal(deltas)
	if err != nil {
		return 0, err
	}
	if len(body) > 8<<20 {
		return 0, authority.ErrInvalid
	}
	digest := records.Hash(body)
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	m, err := p.manifest(ctx, tx)
	if err != nil {
		return 0, err
	}
	var receipts int
	var oldDigest string
	var revision int64
	err = tx.QueryRowContext(ctx, "SELECT count(*),coalesce(max(digest),''),coalesce(max(revision),0) FROM lake.append_batches WHERE tenant='a' AND batch_id=?", batchID).Scan(&receipts, &oldDigest, &revision)
	if err != nil {
		return 0, err
	}
	if receipts != 0 {
		if receipts != 1 || oldDigest != digest || revision <= m.Base || revision > m.Head {
			return 0, authority.ErrInvariant
		}
		return revision, nil
	}
	if m.Versions+int64(len(deltas)) > appendVersionLimit || m.Head == int64(^uint64(0)>>1) || m.Next > int64(^uint64(0)>>1)-int64(len(deltas)) {
		return 0, authority.ErrInvalid
	}
	revision = m.Head + 1
	if p.baseKeys == nil {
		return 0, authority.ErrLocatorUnavailable
	}
	ids := make([]string, len(deltas))
	for i, d := range deltas {
		ids[i] = d.ID
	}
	baseKeys, err := p.baseKeys.Resolve(ctx, p.x.Source, "a", m.Base, ids)
	if err != nil {
		return 0, err
	}
	usedKeys := map[int64]bool{}
	for id, key := range baseKeys {
		if !seen[id] || key <= 0 || key >= m.First || usedKeys[key] {
			return 0, authority.ErrInvariant
		}
		usedKeys[key] = true
	}
	keysJSON, err := json.Marshal(baseKeys)
	if err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE append_stage_raw AS SELECT 'a' AS tenant,value->>'id' AS id,(value->'data')::VARCHAR AS data,?+key::BIGINT AS location,(value->>'deleted')::BOOLEAN AS deleted,?::BIGINT AS revision FROM json_each(?)`, m.Next, revision, string(body))
	if err != nil {
		return 0, err
	}
	// JSON keys are data, not JSON paths/SQL identifiers; arbitrary opaque IDs
	// (including punctuation) are matched by equality. Missing keys mean a
	// proven absence in the COMPLETE frozen directory, never lookup failure.
	_, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE append_stage_raw AS SELECT r.*,k.value::BIGINT AS base_location FROM append_stage_raw r LEFT JOIN json_each(?) k ON r.id=k.key`, string(keysJSON))
	if err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE append_stage_typed AS SELECT tenant,id,doc.account AS p_account,doc.owner AS p_owner,doc.payload AS p_payload,doc.items AS p_items,location FROM (SELECT tenant,id,location,json_transform(data,'{"account":"VARCHAR","owner":"VARCHAR","payload":"VARCHAR","items":[{"label":"VARCHAR","state":"VARCHAR"}]}') AS doc FROM append_stage_raw WHERE NOT deleted)`)
	if err != nil {
		return 0, err
	}
	q, err := p.x.selectElementsFrom(p.c, "", true, "append_stage_typed")
	if err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE append_stage_elements AS "+q, "a"); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "CREATE OR REPLACE TEMP TABLE append_stage_memberships AS "+p.x.membershipSelect("append_stage_elements")); err != nil {
		return 0, err
	}
	var bytes, elements int64
	for _, table := range []string{"append_stage_raw", "append_stage_typed", "append_stage_elements", "append_stage_memberships"} {
		var n int64
		if err = tx.QueryRowContext(ctx, "SELECT coalesce(sum(octet_length(encode(to_json(r)::VARCHAR))),0) FROM "+table+" r").Scan(&n); err != nil {
			return 0, err
		}
		bytes += n
	}
	if err = tx.QueryRowContext(ctx, "SELECT count(*) FROM append_stage_elements").Scan(&elements); err != nil {
		return 0, err
	}
	if bytes > appendByteLimit-m.Bytes || elements > appendElementLimit-m.Elements {
		return 0, authority.ErrInvalid
	}
	for _, kind := range []string{"raw", "typed", "elements", "memberships"} {
		if _, err = tx.ExecContext(ctx, "INSERT INTO lake.append_"+kind+" SELECT * FROM append_stage_"+kind); err != nil {
			return 0, err
		}
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO lake.append_batches VALUES ('a',?,?,?)", batchID, digest, revision); err != nil {
		return 0, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE lake.append_manifest SET revision=?,next_key=?,versions=?,bytes=?,elements=? WHERE tenant='a'", revision, m.Next+int64(len(deltas)), m.Versions+int64(len(deltas)), m.Bytes+bytes, m.Elements+elements); err != nil {
		return 0, err
	}
	if stop == "before_commit" {
		return 0, errLocatedCrash
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	if stop == "after_commit" {
		return 0, errLocatedCrash
	}
	return revision, nil
}

// NOT MATERIALIZED preserves predicate pushdown into the base/index branches.
// The shadow set includes ALL hot heads, not only matching/live array elements.
func appendRelations(m appendManifest) string {
	return fmt.Sprintf(`WITH append_ranked AS (
 SELECT tenant,id,location,deleted,base_location,row_number() OVER (PARTITION BY tenant,id ORDER BY revision DESC) AS rank
 FROM lake.append_raw WHERE tenant=$1 AND revision>%d AND revision<=%d
), append_heads AS MATERIALIZED (
 SELECT tenant,id,location,deleted,base_location FROM append_ranked WHERE rank=1
), current_elements AS NOT MATERIALIZED (
 SELECT b.* FROM lake.event_elements b ANTI JOIN append_heads h ON b.parent_location=h.base_location WHERE b.tenant=$1
 UNION ALL SELECT d.* FROM lake.append_elements d SEMI JOIN append_heads h ON d.parent_location=h.location AND NOT h.deleted WHERE d.tenant=$1
), current_memberships AS NOT MATERIALIZED (
 SELECT b.* FROM lake.base_memberships b ANTI JOIN append_heads h ON b.parent_location=h.base_location WHERE b.tenant=$1
 UNION ALL SELECT d.* FROM lake.append_memberships d SEMI JOIN append_heads h ON d.parent_location=h.location AND NOT h.deleted WHERE d.tenant=$1
), current_events AS NOT MATERIALIZED (
 SELECT b.* FROM lake.join_events b ANTI JOIN append_heads h ON b.tenant=h.tenant AND b.id=h.id WHERE b.tenant=$1
 UNION ALL SELECT d.* FROM lake.append_typed d SEMI JOIN append_heads h ON d.tenant=h.tenant AND d.id=h.id AND d.location=h.location AND NOT h.deleted WHERE d.tenant=$1
), current_raw AS NOT MATERIALIZED (
 SELECT b.* FROM lake.raw_events b ANTI JOIN append_heads h ON b.tenant=h.tenant AND b.id=h.id WHERE b.tenant=$1
 UNION ALL SELECT d.tenant,d.id,d.data,d.location FROM lake.append_raw d SEMI JOIN append_heads h ON d.tenant=h.tenant AND d.id=h.id AND d.location=h.location AND NOT h.deleted WHERE d.tenant=$1
) `, m.Base, m.Head)
}

func (p appendPublisher) read(ctx context.Context, tx *sql.Tx, v int, wants [][5]int64, typed bool) error {
	_, err := p.readMeasured(ctx, tx, v, wants, typed)
	return err
}

// Durations exclude queueing/BeginTx, and never cache authority across snapshots.
func (p appendPublisher) readMeasured(ctx context.Context, tx *sql.Tx, v int, wants [][5]int64, typed bool, stringShadow ...bool) (map[string]any, error) {
	metric := map[string]any{}
	at := time.Now()
	m, err := p.manifest(ctx, tx)
	metric["metadata_us"] = time.Since(at).Microseconds()
	if err != nil {
		return metric, err
	}
	if m.Head < 1 || m.Head >= int64(len(wants)) {
		return metric, authority.ErrInvariant
	}
	at = time.Now()
	var q string
	var args []any
	if typed {
		q, args, err = p.c.compile(skewPlan(v), "a", true)
		// Exact compiler-owned relation token; no model/user SQL rewriting.
		q = strings.ReplaceAll(q, "lake."+scaleIdentifier("join_events"), "current_events")
	} else if len(stringShadow) == 0 {
		q, args, err = p.x.compileMembership(p.c, skewPlan(v), "a", "current_memberships")
	} else {
		q, args, err = p.x.compileSelectiveFrom(p.c, skewPlan(v), "a", "current_elements")
	}
	if err != nil {
		return metric, err
	}
	metric["compile_us"] = time.Since(at).Microseconds()
	at = time.Now()
	relations := appendRelations(m)
	if len(stringShadow) > 0 && stringShadow[0] {
		// Retain the former exact SQL as an A/B control. These are fixed,
		// compiler-owned tokens, never caller text or plan fragments.
		relations = strings.Replace(relations, "b.parent_location=h.base_location", "b.tenant=h.tenant AND b.parent_id=h.id", 1)
		relations = strings.Replace(relations, "d.parent_location=h.location AND NOT h.deleted", "d.tenant=h.tenant AND d.parent_id=h.id AND d.parent_location=h.location AND NOT h.deleted", 1)
	}
	var got int64
	if err = tx.QueryRowContext(ctx, relations+q, args...).Scan(&got); err != nil {
		return metric, err
	}
	metric["query_us"] = time.Since(at).Microseconds()
	metric["revision"] = m.Head
	if got != wants[m.Head][v] {
		return metric, fmt.Errorf("WRONG ANSWER overlay revision=%d variant=%d typed=%v got=%d want=%d", m.Head, v, typed, got, wants[m.Head][v])
	}
	return metric, nil
}
