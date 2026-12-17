package architecture

// Qualification-only tuple membership projection. This is a physical index,
// not a cache of answers to particular questions. Element ordinals and raw
// payloads remain in the original index/source for other query shapes.
import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"jsonstorage/internal/authority"
)

func (x elementIndex) membershipSelect(relation string) string {
	cols := []string{"tenant", "bucket", "parent_location"}
	for i := range x.Roots {
		cols = append(cols, scaleIdentifier(fmt.Sprintf("r%d", i)))
	}
	for i := range x.Children {
		cols = append(cols, scaleIdentifier(fmt.Sprintf("e%d", i)))
	}
	return "SELECT DISTINCT " + strings.Join(cols, ",") + " FROM " + relation
}

func (x elementIndex) compileMembership(c scaleCatalog, p scalePlan, tenant, relation string) (string, []any, error) {
	if !x.PhysicalIdentity {
		return "", nil, authority.ErrInvariant
	}
	return x.compileUniqueMembership(c, p, tenant, relation)
}

// The caller supplies a covered relation containing one complete tuple per
// parent, with one visible version and functionally dependent root values.
// Opaque IDs are valid identities too; they must not be hashed into fake numeric
// placements. This helper does not establish coverage or uniqueness itself.
func (x elementIndex) compileUniqueMembership(c scaleCatalog, p scalePlan, tenant, relation string) (string, []any, error) {
	return x.compileUniqueMembershipAccess(c, p, tenant, relation, true)
}

func (x elementIndex) compileUniqueMembershipAccess(c scaleCatalog, p scalePlan, tenant, relation string, bucketed bool) (string, []any, error) {
	q, args, err := x.compileSelectiveAccess(c, p, tenant, relation, bucketed)
	if err != nil || p.Operation != "record_count" || len(p.Any) != 1 {
		return q, args, err
	}
	// A parent can have many tuples. Only equality on EVERY indexed child
	// reduces a matching tuple to at most one row per parent. Root values are
	// functionally determined by the validated parent placement. Never infer
	// uniqueness from an anchor alone, a sample, or a model's suggestion.
	for _, child := range x.Children {
		found := false
		for _, w := range p.Any[0].Where {
			found = found || w.Field == child
		}
		if !found {
			return q, args, nil
		}
	}
	prefix := "SELECT count(DISTINCT r." + x.parentIdentity() + ") FROM "
	if !strings.HasPrefix(q, prefix) {
		return "", nil, authority.ErrInvariant
	}
	return "SELECT count(*) FROM " + strings.TrimPrefix(q, prefix), args, nil
}

func (p appendPublisher) createMembership(ctx context.Context, tx *sql.Tx) error {
	q := p.x.membershipSelect("lake.event_elements")
	for _, stmt := range []string{
		"CREATE TABLE lake.base_memberships AS " + q + " LIMIT 0",
		"ALTER TABLE lake.base_memberships SET PARTITIONED BY (tenant,bucket)",
		"CREATE TABLE lake.append_memberships AS SELECT * FROM lake.base_memberships LIMIT 0",
	} {
		// Local DuckDB unit tables don't support DuckLake partition metadata.
		if strings.HasPrefix(stmt, "ALTER") {
			var engine string
			if err := tx.QueryRowContext(ctx, "SELECT type FROM duckdb_databases() WHERE database_name='lake'").Scan(&engine); err != nil {
				return err
			}
			if engine != "ducklake" {
				continue
			}
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// Chunk by actual placements, not caller ID syntax or a dense-key
	// assumption. Each parent and all of its tuples belongs to one chunk.
	// This caps the fixture builder at 128 * 62,500 parents; it is NOT the
	// production online build/rebase scheduler or an arbitrary-array bound.
	rows, err := tx.QueryContext(ctx, `SELECT min(location),max(location) FROM
 (SELECT location,row_number() OVER (ORDER BY location) AS n FROM lake.join_events WHERE tenant='a')
 GROUP BY ((n-1)//62500) ORDER BY 1 LIMIT 129`)
	if err != nil {
		return err
	}
	var ranges [][2]int64
	for rows.Next() {
		var r [2]int64
		if err := rows.Scan(&r[0], &r[1]); err != nil {
			rows.Close()
			return err
		}
		ranges = append(ranges, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	if len(ranges) > 128 {
		return authority.ErrInvalid
	}
	for _, r := range ranges {
		if _, err := tx.ExecContext(ctx, "INSERT INTO lake.base_memberships "+q+" WHERE tenant='a' AND parent_location BETWEEN ? AND ? ORDER BY bucket,e0,parent_location", r[0], r[1]); err != nil {
			return err
		}
	}
	return nil
}

func (p appendPublisher) checkMembership(ctx context.Context, tx *sql.Tx) error {
	m, err := p.manifest(ctx, tx)
	if err != nil {
		return err
	}
	// Compare complete tuple sets for every old/new shadowed placement,
	// including deleted and empty-array parents. EXCEPT ALL catches duplicates.
	prefix := appendRelations(m) + `, membership_keys AS (
 SELECT location AS k FROM append_heads UNION SELECT base_location FROM append_heads
), expected_members AS (` + p.x.membershipSelect("current_elements") + ` WHERE parent_location IN (SELECT k FROM membership_keys)
), actual_members AS (SELECT * FROM current_memberships WHERE parent_location IN (SELECT k FROM membership_keys)) `
	var differences int64
	err = tx.QueryRowContext(ctx, prefix+`SELECT
 (SELECT count(*) FROM (SELECT * FROM actual_members EXCEPT ALL SELECT * FROM expected_members)) +
 (SELECT count(*) FROM (SELECT * FROM expected_members EXCEPT ALL SELECT * FROM actual_members))`, "a").Scan(&differences)
	if err != nil {
		return err
	}
	if differences != 0 {
		return fmt.Errorf("membership tuple mismatch: %d", differences)
	}
	return nil
}

func TestMembershipPredicates(t *testing.T) {
	ctx := context.Background()
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, x := selectiveCatalog(t)
	x.Placement, x.PhysicalIdentity = true, true
	runSQL(t, ctx, db, `CREATE TABLE tuples(tenant VARCHAR,bucket VARCHAR,parent_location BIGINT,r0 VARCHAR,r1 VARCHAR,e0 VARCHAR,e1 VARCHAR)`)
	for _, row := range []struct {
		tenant       string
		key          int
		label, state string
	}{
		{"a", 1, "active", "ready"}, {"a", 1, "active", "ready"}, {"a", 1, "active", "other"},
		{"a", 2, "active", "other"}, {"a", 2, "decoy", "ready"}, {"other", 1, "active", "ready"},
	} {
		if _, err := db.ExecContext(ctx, "INSERT INTO tuples VALUES (?,?,?,'a0','u7',?,?)", row.tenant, indexBucket(row.label), row.key, row.label, row.state); err != nil {
			t.Fatal(err)
		}
	}
	runSQL(t, ctx, db, "CREATE TABLE members AS "+x.membershipSelect("tuples"))
	for i := 0; i < 4; i++ {
		p := skewPlan(1)
		want, direct := int64(1), true
		switch i {
		case 1:
			p.Any[0].Where = p.Any[0].Where[:1] // Two tuples for parent 1: still one parent.
			want, direct = 2, false
		case 2:
			p = skewPlan(4) // Conditions may be satisfied by different elements.
			direct = false
		case 3:
			p.Any[0].Where = append(p.Any[0].Where[:1], p.Any[0].Where[0])
			want, direct = 2, false // Repeated anchor isn't complete tuple coverage.
		}
		q, args, err := x.compileMembership(c, p, "a", "members")
		if err != nil || strings.HasPrefix(q, "SELECT count(*) FROM ") != direct {
			t.Fatal("count proof", i, err, q)
		}
		var got int64
		if err := db.QueryRowContext(ctx, q, args...).Scan(&got); err != nil || got != want {
			t.Fatal("membership semantics", i, err, got, want)
		}
	}
}
