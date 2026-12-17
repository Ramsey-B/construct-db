package architecture

// Small executable semantic kernel for the next architecture candidate. This
// does NOT supply a durable publisher, coverage manifest, API or scale approval.
import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"jsonstorage/internal/authority"
)

type overlaySnapshot struct {
	Tenant      string
	Base, Head  int64
	MaxVersions int
}

// The base must be a validated immutable current-record generation. Its
// uniqueness and generation identity must be established at publication, not
// by scanning the cold dataset on every read. Only the bounded hot side is
// ranked. Tenant and visibility bounds are bound parameters, never model SQL.
func overlayCurrent(ctx context.Context, tx *sql.Tx, s overlaySnapshot) (string, []any, error) {
	if s.Tenant == "" || s.Base < 1 || s.Head < s.Base || s.MaxVersions < 1 || s.MaxVersions > 4096 {
		return "", nil, authority.ErrInvalid
	}
	// Include unpublished/retired hot rows in the resource bound. A watermark
	// cannot hide unbounded retained history. Never LIMIT the actual answer.
	rows, err := tx.QueryContext(ctx, "SELECT id,revision,(deleted IS NULL OR (NOT deleted AND data IS NULL)) FROM lake.overlay_delta WHERE tenant=? LIMIT ?", s.Tenant, s.MaxVersions+1)
	if err != nil {
		return "", nil, err
	}
	type version struct {
		id       string
		revision int64
	}
	seen := map[version]bool{}
	n := 0
	for rows.Next() {
		var v version
		var invalid bool
		if err = rows.Scan(&v.id, &v.revision, &invalid); err != nil {
			rows.Close()
			return "", nil, err
		}
		n++
		if n > s.MaxVersions {
			rows.Close()
			return "", nil, fmt.Errorf("hot delta capacity exceeded; publication/compaction required")
		}
		if invalid || v.id == "" || v.revision <= s.Base || seen[v] {
			rows.Close()
			return "", nil, authority.ErrInvariant
		}
		seen[v] = true
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return "", nil, err
	}
	return `WITH ranked_delta AS (
 SELECT tenant,id,revision,deleted,data,
 row_number() OVER (PARTITION BY tenant,id ORDER BY revision DESC) AS version_rank
 FROM lake.overlay_delta WHERE tenant=$1 AND revision>$2 AND revision<=$3
), delta_heads AS (
 SELECT tenant,id,revision,deleted,data FROM ranked_delta WHERE version_rank=1
), current_records AS (
 SELECT b.tenant,b.id,b.revision,b.deleted,b.data FROM lake.overlay_base b
 ANTI JOIN delta_heads h ON b.tenant=h.tenant AND b.id=h.id
 WHERE b.tenant=$1 AND NOT b.deleted
 UNION ALL
 SELECT tenant,id,revision,deleted,data FROM delta_heads WHERE NOT deleted
) `, []any{s.Tenant, s.Base, s.Head}, nil
}

func TestOverlayCurrentSemantics(t *testing.T) {
	db, err := authority.OpenPrivateLakeEngine(authority.DefaultLakeEngineLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"ATTACH ':memory:' AS lake",
		"CREATE TABLE lake.overlay_base(tenant VARCHAR,id VARCHAR,revision BIGINT,deleted BOOLEAN,data JSON)",
		"CREATE TABLE lake.overlay_delta AS SELECT * FROM lake.overlay_base LIMIT 0",
		`INSERT INTO lake.overlay_base VALUES
 ('a','p',1,false,'{"kind":"parent","scope":"s0","owner":"u7","items":[{"label":"x","state":"ready"},{"label":"x","state":"ready"}]}'),
 ('a','q',1,false,'{"kind":"parent","scope":"s0","owner":"u7","items":[{"label":"x","state":"other"},{"label":"y","state":"ready"}]}'),
 ('a','t0',1,false,'{"kind":"target","scope":"s0","key":"u7"}'),
 ('a','t1',1,false,'{"kind":"target","scope":"s1","key":"u7"}'),
 ('b','p',1,false,'{"kind":"parent","scope":"s0","owner":"u7","items":[{"label":"x","state":"ready"}]}')`,
		`INSERT INTO lake.overlay_delta VALUES
 ('a','p',2,false,'{"kind":"parent","scope":"s0","owner":"u7","items":[]}'),
 ('a','q',2,true,'{}'),
 ('a','p',3,false,'{"kind":"parent","scope":"s1","owner":"u7","items":[{"label":"x","state":"ready"}]}'),
 ('a','q',3,false,'{"kind":"parent","scope":"s0","owner":"u7","items":[{"label":"x","state":"other"},{"label":"y","state":"ready"}]}'),
 ('a','p',4,true,'{}'),
 ('a','q',4,false,'{"kind":"parent","scope":"s0","owner":"u7","items":null}'),
 ('a','future',99,false,'{"kind":"parent","items":[{"label":"x","state":"ready"}]}'),
 ('b','p',2,true,'{}')`,
	} {
		runSQL(t, ctx, db, q)
	}
	queries := []string{
		`SELECT count(*) FROM current_records WHERE (data->>'kind')='parent'`,
		`SELECT count(*) FROM current_records r WHERE EXISTS (SELECT 1 FROM json_each(r.data->'items') e WHERE (e.value->>'label')='x' AND (e.value->>'state')='ready')`,
		`SELECT count(*) FROM current_records r WHERE EXISTS (SELECT 1 FROM json_each(r.data->'items') e WHERE (e.value->>'label')='x') AND EXISTS (SELECT 1 FROM json_each(r.data->'items') e WHERE (e.value->>'label')='y' AND (e.value->>'state')='ready')`,
		`SELECT count(*) FROM current_records t WHERE (t.data->>'kind')='target' AND EXISTS (SELECT 1 FROM current_records r WHERE (r.data->>'kind')='parent' AND (r.data->>'scope')=(t.data->>'scope') AND (r.data->>'owner')=(t.data->>'key') AND EXISTS (SELECT 1 FROM json_each(r.data->'items') e WHERE (e.value->>'label')='x' AND (e.value->>'state')='ready'))`,
	}
	for revision, want := range map[int64][4]int64{1: {2, 1, 1, 1}, 2: {1, 0, 0, 0}, 3: {2, 1, 1, 1}, 4: {1, 0, 0, 0}} {
		t.Run(fmt.Sprint(revision), func(t *testing.T) {
			tx, e := db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback()
			prefix, args, e := overlayCurrent(ctx, tx, overlaySnapshot{"a", 1, revision, 64})
			if e != nil {
				t.Fatal(e)
			}
			for i, q := range queries {
				var got int64
				if e = tx.QueryRowContext(ctx, prefix+q, args...).Scan(&got); e != nil || got != want[i] {
					t.Fatal("overlay answer", revision, i, got, want[i], e)
				}
			}
		})
	}
	for _, tc := range []struct {
		name, sql string
		budget    int
		invariant bool
	}{
		{"duplicate_revision", `INSERT INTO lake.overlay_delta SELECT * FROM lake.overlay_delta WHERE tenant='a' AND id='p' AND revision=2`, 64, true},
		{"invalid_generation", `INSERT INTO lake.overlay_delta VALUES ('a','bad',1,false,'{}')`, 64, true},
		{"null_delete_flag", `INSERT INTO lake.overlay_delta VALUES ('a','bad',2,NULL,'{}')`, 64, true},
		{"missing_live_payload", `INSERT INTO lake.overlay_delta VALUES ('a','bad',2,false,NULL)`, 64, true},
		{"retained_version_budget", "", 6, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, e := db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback()
			if tc.sql != "" {
				if _, e = tx.ExecContext(ctx, tc.sql); e != nil {
					t.Fatal(e)
				}
			}
			_, _, e = overlayCurrent(ctx, tx, overlaySnapshot{"a", 1, 4, tc.budget})
			if e == nil || tc.invariant && !errors.Is(e, authority.ErrInvariant) {
				t.Fatal("unsafe overlay accepted", e)
			}
		})
	}
}
