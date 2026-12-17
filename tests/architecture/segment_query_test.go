package architecture

// Qualification-only adapter from a leased segment bundle to the existing
// validated membership compiler. No model SQL, result cache, or ID coercion.
import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func segmentDefinition(t *testing.T) (scaleCatalog, elementIndex) {
	t.Helper()
	c, x := selectiveCatalog(t)
	c.Sources[0].Table = "segment_raw"
	c.Sources[1].Table = "segment_targets"
	x.Table = "segment_members"
	return c, x
}

func (s segmentStore) fingerprint() string {
	// Include target shapes and relationship keys, not only the source index.
	// This fixture has a fixed catalog; statistics/schema evolution are not
	// implemented by hashing a changing inferred catalog on each publication.
	fields := map[string][]records.Field{}
	tables := map[string]string{}
	for _, source := range s.catalog.Sources {
		fields[source.ID] = source.Fields
		tables[source.ID] = source.Table
	}
	rowLimit, hotLimit := s.limits()
	b, _ := json.Marshal(struct {
		Layout  string
		Catalog scaleCatalog
		Index   elementIndex
		Fields  map[string][]records.Field
		Tables  map[string]string
		Rows    int64
		Hot     int64
		Parts   int
	}{"segment-membership-v5-generation-key", s.catalog, s.index, fields, tables, rowLimit, hotLimit, s.partCount()})
	return records.Hash(b)
}

func (s segmentStore) coverage(ctx context.Context, tx *sql.Tx, part int, gen, head int64) error {
	var n int
	var floor, published int64
	var fingerprint string
	if err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(max(floor),0),coalesce(max(head),0),coalesce(max(fingerprint),'')
 FROM lake.segment_generations WHERE tenant=? AND segment=? AND generation=?`, s.tenant, part, gen).Scan(&n, &floor, &published, &fingerprint); err != nil {
		return err
	}
	if n != 1 || gen < 1 || floor < 1 || head < floor || head > published || fingerprint != s.fingerprint() {
		return authority.ErrInvariant
	}
	return nil
}

func (s segmentStore) leased(ctx context.Context, tx *sql.Tx, lease string) ([]segmentState, error) {
	bundle := make([]segmentState, s.partCount())
	seen := make([]bool, s.partCount())
	rows, err := tx.QueryContext(ctx, "SELECT segment,generation,head FROM lake.segment_leases WHERE tenant=? AND lease=?", s.tenant, lease)
	if err != nil {
		return bundle, err
	}
	for rows.Next() {
		var part int
		var m segmentState
		if err = rows.Scan(&part, &m.Generation, &m.Head); err != nil {
			rows.Close()
			return bundle, err
		}
		if part < 0 || part >= s.partCount() || seen[part] {
			rows.Close()
			return bundle, authority.ErrInvariant
		}
		seen[part], bundle[part] = true, m
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return bundle, err
	}
	for part, m := range bundle {
		if !seen[part] {
			return bundle, authority.ErrInvariant
		}
		if err = s.coverage(ctx, tx, part, m.Generation, m.Head); err != nil {
			return bundle, err
		}
	}
	return bundle, nil
}

func (s segmentStore) queryTx(ctx context.Context, tx *sql.Tx, lease string, p scalePlan) (int64, error) {
	// Coverage, leases and rows are read in one native transaction. A missing
	// segment cannot quietly become an undercount or a fallback to current data.
	if lease == "" {
		return 0, authority.ErrInvariant
	}
	view, err := s.readView(ctx, tx, lease)
	if err != nil {
		return 0, err
	}
	return s.queryReadView(ctx, tx, view, p)
}

// Transaction-local authority, never a cross-query cache or caller-provided
// list. Pair the validated generation/head vector with the transaction and
// definition that established it; execution must use that exact transaction.
type segmentReadView struct {
	tx                        *sql.Tx
	tenant, definition, lease string
	states                    []segmentState
}

func (s segmentStore) readView(ctx context.Context, tx *sql.Tx, lease string) (segmentReadView, error) {
	if tx == nil {
		return segmentReadView{}, authority.ErrInvariant
	}
	var states []segmentState
	var err error
	if lease == "" {
		states, err = s.currentBundle(ctx, tx)
	} else {
		states, err = s.leased(ctx, tx, lease)
	}
	if err != nil {
		return segmentReadView{}, err
	}
	return segmentReadView{tx: tx, tenant: s.tenant, definition: s.fingerprint(), lease: lease, states: states}, nil
}

func (s segmentStore) queryReadView(ctx context.Context, tx *sql.Tx, view segmentReadView, p scalePlan) (int64, error) {
	at := time.Now()
	q, args, err := s.prunedMemberSQL(tx, view, p)
	s.noteReadTiming("compile_go", at)
	if err != nil {
		return 0, err
	}
	var result int64
	at = time.Now()
	err = tx.QueryRowContext(ctx, q, args...).Scan(&result)
	s.noteReadTiming("native_plan_execute", at)
	return result, err
}

func (s segmentStore) noteReadTiming(stage string, at time.Time) {
	if s.readTiming != nil {
		s.readTiming(stage, time.Since(at))
	}
}

// Retain the established catalog visibility join/cardinality information.
// Only the physical key filter comes from the already validated read view;
// both metadata reads and data execution remain inside the same transaction.
func (s segmentStore) prunedMemberSQL(tx *sql.Tx, view segmentReadView, p scalePlan) (string, []any, error) {
	if tx == nil || view.tx != tx || view.tenant != s.tenant || view.definition != s.fingerprint() || len(view.states) != s.partCount() {
		return "", nil, authority.ErrInvariant
	}
	keys := make([]string, 0, len(view.states))
	for part, m := range view.states {
		if m.Generation < 1 || m.Head < 1 {
			return "", nil, authority.ErrInvariant
		}
		keys = append(keys, fmt.Sprintf("%d/%d", m.Generation, part))
	}
	if s.unpruned {
		keys = nil // Scope/coverage validation above remains mandatory in the control.
	}
	return s.memberSQL(view.lease, p, false, keys...)
}

// One-column composite routing keys enable native file pruning without
// expanding visibility/independent-existential joins across UNION branches.
// Keys encode only server-owned generation/segment pairs, never record IDs.
// Hot tables stay tenant-packed and retain the exact generation/head joins.
func (s segmentStore) boundMemberSQL(tx *sql.Tx, view segmentReadView, p scalePlan, prune bool) (string, []any, error) {
	if tx == nil || view.tx != tx || view.tenant != s.tenant || view.definition != s.fingerprint() || len(view.states) != s.partCount() {
		return "", nil, authority.ErrInvariant
	}
	q, args, err := s.index.compileUniqueMembershipAccess(s.catalog, p, s.tenant, "visible_members", false)
	if err != nil {
		return "", nil, err
	}
	values := make([]string, 0, len(view.states))
	keys := make([]string, 0, len(view.states))
	for part, m := range view.states {
		if m.Generation < 1 || m.Head < 1 {
			return "", nil, authority.ErrInvariant
		}
		args = append(args, m.Generation, m.Head)
		gen, head := fmt.Sprintf("$%d::BIGINT", len(args)-1), fmt.Sprintf("$%d::BIGINT", len(args))
		values = append(values, fmt.Sprintf("(%d,%s,%s)", part, gen, head))
		if prune {
			args = append(args, fmt.Sprintf("%d/%d", m.Generation, part))
			keys = append(keys, fmt.Sprintf("$%d", len(args)))
		}
	}
	pinned := "SELECT $1 AS tenant,v.* FROM (VALUES " + strings.Join(values, ",") + ") v(segment,generation,head)"
	relation := segmentMemberRelation
	if prune {
		relation = "(SELECT * FROM lake.segment_members WHERE tenant=$1 AND generation_key IN (" + strings.Join(keys, ",") + ") UNION ALL SELECT * FROM lake.segment_hot_members WHERE tenant=$1)"
	}
	return segmentMemberPrefix(pinned, relation, false) + q, args, nil
}

// bucketed=true retains the previous query solely for matched diagnostics.
// The actual segment layout has no stored/partitioned bucket, so normal reads
// keep exact label equality without paying for a redundant computed hash.
func (s segmentStore) memberSQL(lease string, p scalePlan, bucketed bool, keys ...string) (string, []any, error) {
	q, args, err := s.index.compileUniqueMembershipAccess(s.catalog, p, s.tenant, "visible_members", bucketed)
	if err != nil {
		return "", nil, err
	}
	pinned := "SELECT tenant,segment,generation,head FROM lake.segment_manifest WHERE tenant=$1"
	if lease != "" {
		args = append(args, lease)
		pinned = fmt.Sprintf("SELECT tenant,segment,generation,head FROM lake.segment_leases WHERE tenant=$1 AND lease=$%d", len(args))
	}
	relation := segmentMemberRelation
	if len(keys) != 0 {
		params := make([]string, 0, len(keys))
		for _, key := range keys {
			args = append(args, key)
			params = append(params, fmt.Sprintf("$%d", len(args)))
		}
		relation = "(SELECT * FROM lake.segment_members WHERE tenant=$1 AND generation_key IN (" + strings.Join(params, ",") + ") UNION ALL SELECT * FROM lake.segment_hot_members WHERE tenant=$1)"
	}
	return segmentMemberPrefix(pinned, relation, bucketed) + q, args, nil
}

func segmentMemberPrefix(pinned, relation string, bucketed bool) string {
	// Empty arrays/tombstones shadow old memberships because heads come from
	// raw versions, never the possibly empty membership projection.
	return fmt.Sprintf(`WITH pinned AS MATERIALIZED (
 %s
), hot_heads AS MATERIALIZED (
 SELECT r.tenant,r.segment,r.generation,r.id,r.revision,r.deleted
 FROM lake.segment_hot_raw r JOIN pinned p USING(tenant,segment,generation)
 WHERE NOT r.is_base AND r.revision<=p.head
 QUALIFY row_number() OVER(PARTITION BY r.tenant,r.segment,r.id ORDER BY r.revision DESC)=1
), visible_members AS NOT MATERIALIZED (
 SELECT %s
 FROM %s m JOIN pinned p USING(tenant,segment,generation)
 LEFT JOIN hot_heads h ON m.tenant=h.tenant AND m.segment=h.segment AND m.generation=h.generation AND m.id=h.id
 WHERE m.revision<=p.head AND (h.id IS NULL OR (m.revision=h.revision AND NOT h.deleted))
) `, pinned, segmentMembershipProjection(bucketed), relation)
}

func segmentMembershipProjection(bucketed bool) string {
	q := "m.tenant,m.id AS parent_id,m.account AS r0,m.owner AS r1,m.label AS e0,m.state AS e1"
	if bucketed {
		q += ",substring(sha256(m.label),1,1) AS bucket"
	}
	return q
}

func (s segmentStore) query(ctx context.Context, lease string, p scalePlan) (int64, error) {
	defer s.enter()()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	return s.queryTx(ctx, tx, lease, p)
}

// Fixed immutable target fixture, deliberately NOT a target mutation protocol.
// Duplicate compound keys represent distinct records and must count twice.
func segmentTargets(t *testing.T, ctx context.Context, s segmentStore) {
	t.Helper()
	_, err := s.db.ExecContext(ctx, `CREATE TABLE lake.segment_targets AS
 SELECT 'a' AS tenant,'target-'||i::VARCHAR AS id,'a'||(i%4)::VARCHAR AS p_account,'u'||(i//4)::VARCHAR AS p_key FROM range(80) t(i)
 UNION ALL SELECT 'a','duplicate-key','a0','u0'
 UNION ALL SELECT 'a','wrong-account','outside','u0'
 UNION ALL SELECT 'b','wrong-tenant','a0','u0'`)
	if err != nil {
		t.Fatal(err)
	}
}

func segmentQueryOracle(t *testing.T, expected map[string]string) [5]int64 {
	t.Helper()
	var counts [5]int64
	keys := map[[2]string]bool{}
	for _, raw := range expected {
		var d skewDocument
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			t.Fatal(err)
		}
		for v, match := range skewMembership(&d) {
			if match && v != 2 {
				counts[v]++
			}
		}
		if skewMembership(&d)[2] {
			keys[[2]string{d.Account, d.Owner}] = true
		}
	}
	for i := 0; i < 80; i++ {
		if keys[[2]string{fmt.Sprintf("a%d", i%4), fmt.Sprintf("u%d", i/4)}] {
			counts[2]++
		}
	}
	if keys[[2]string{"a0", "u0"}] {
		counts[2]++
	}
	return counts
}

func TestSegmentQueryGuards(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "ATTACH ':memory:' AS lake"); err != nil {
		t.Fatal(err)
	}
	c, x := segmentDefinition(t)
	s := segmentStore{db: db, tenant: "a", catalog: c, index: x}
	seed, _ := segmentSeed()
	if err = s.init(ctx, seed); err != nil {
		t.Fatal(err)
	}
	segmentTargets(t, ctx, s)
	if err = s.pin(ctx, "reader"); err != nil {
		t.Fatal(err)
	}
	for name, mutation := range map[string]string{
		"missing segment":      "DELETE FROM lake.segment_leases WHERE segment=0",
		"duplicate segment":    "INSERT INTO lake.segment_leases SELECT * FROM lake.segment_leases WHERE segment=0",
		"unexpected segment":   "INSERT INTO lake.segment_leases VALUES ('a','reader',8,1,1)",
		"missing generation":   "DELETE FROM lake.segment_generations WHERE segment=0",
		"duplicate generation": "INSERT INTO lake.segment_generations SELECT * FROM lake.segment_generations WHERE segment=0",
		"wrong fingerprint":    "UPDATE lake.segment_generations SET fingerprint='stale' WHERE segment=0",
		"future head":          "UPDATE lake.segment_leases SET head=2 WHERE segment=0",
		"before base floor":    "UPDATE lake.segment_generations SET floor=2,head=2 WHERE segment=0",
		"invalid floor":        "UPDATE lake.segment_generations SET floor=0 WHERE segment=0",
		"wrong tenant":         "UPDATE lake.segment_leases SET tenant='b'",
	} {
		t.Run(name, func(t *testing.T) {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err = tx.ExecContext(ctx, mutation); err != nil {
				t.Fatal(err)
			}
			if _, err = s.queryTx(ctx, tx, "reader", skewPlan(1)); !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("invalid coverage answered", err)
			}
		})
	}
	for _, change := range []string{"target table", "relationship keys", "index"} {
		t.Run(change, func(t *testing.T) {
			other := s
			other.catalog, other.index = segmentDefinition(t)
			switch change {
			case "target table":
				other.catalog.Sources[1].Table = "unrelated_targets"
			case "relationship keys":
				other.catalog.Relationships[0].Keys = other.catalog.Relationships[0].Keys[:1]
			case "index":
				other.index.Children = other.index.Children[:1]
			}
			if _, err = other.query(ctx, "reader", skewPlan(2)); !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("changed definition answered", err)
			}
		})
	}
	// Colliding IDs, segment/generation/revisions and lease names in another
	// tenant must not multiply source matches or leak through compound joins.
	for _, q := range []string{
		"INSERT INTO lake.segment_leases SELECT 'b',lease,segment,generation,head FROM lake.segment_leases WHERE tenant='a'",
		"INSERT INTO lake.segment_generations SELECT 'b',segment,generation,floor,head,fingerprint FROM lake.segment_generations WHERE tenant='a'",
		"INSERT INTO lake.segment_raw SELECT 'b',segment,generation,is_base,revision,id,deleted,data,doc FROM lake.segment_raw WHERE tenant='a'",
		"INSERT INTO lake.segment_members SELECT 'b',segment,generation,revision,id,label,state,account,owner,is_base,generation_key FROM lake.segment_members WHERE tenant='a'",
	} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for v, want := range [5]int64{1, 64, 65, 16, 8} {
		if got, err := s.query(ctx, "reader", skewPlan(v)); err != nil || got != want {
			t.Fatal("tenant isolation/array correlation", v, got, want, err)
		}
	}
}
