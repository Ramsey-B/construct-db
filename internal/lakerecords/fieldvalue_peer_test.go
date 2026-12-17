package lakerecords

import (
	"testing"

	"jsonstorage/internal/jsonprofile"
)

// Publication holds the shared shard locks. A reader can already hold a
// peer work row while waiting on a shard, and a publisher can hold its
// parent while waiting on query scopes. Neither may block a peer rebase.
func TestFieldValuePeerRebase(t *testing.T) {
	for _, lock := range []string{"parent", "work"} {
		t.Run(lock, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t)
			if err := a.ReleaseFieldValueCut(ctx, cut); err != nil {
				t.Fatal(err)
			}
			db := a.control
			posting := cut.Table + "_p"
			occ := TableSnapshot{TableUUID: cut.Snapshot.TableUUID, SnapshotID: 22}
			post := TableSnapshot{TableUUID: "30000000-0000-0000-0000-000000000001", SnapshotID: 32}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_shards(namespace,table_name,table_uuid,observed_snapshot) VALUES($1,$2,$3,'31')`, a.namespace, posting, post.TableUUID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET completed=requested,backfill_required=false,posting_table_name=$2,posting_table_uuid=$3,posting_snapshot='31',posting_content_revision='31',derived_content_revision='21' WHERE namespace=$1`, a.namespace, posting, post.TableUUID); err != nil {
				t.Fatal(err)
			}
			busy := scopeKey(fieldValueScope(cut.Coverage.Scope))
			peer := jsonprofile.Collection{TenantID: cut.Coverage.Scope.Tenant, CollectionID: "idle"}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4)`, a.namespace, scopeKey(peer), peer.TenantID, peer.CollectionID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work
SELECT (jsonb_populate_record(w, jsonb_build_object('scope', $2::text))).*
FROM lake_admission.field_value_work w WHERE namespace=$1 AND scope=$3`, a.namespace, scopeKey(peer), busy); err != nil {
				t.Fatal(err)
			}

			holder, err := db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Rollback()
			stmt := `SELECT scope FROM lake_admission.collections WHERE namespace=$1 AND scope=$2 FOR UPDATE`
			if lock == "work" {
				stmt = `SELECT scope FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2 FOR SHARE`
			}
			var held string
			if err = holder.QueryRowContext(ctx, stmt, a.namespace, busy).Scan(&held); err != nil {
				t.Fatal(err)
			}
			publish := func() {
				t.Helper()
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer tx.Rollback()
				if _, err = tx.ExecContext(ctx, `SET LOCAL lock_timeout='400ms'`); err != nil {
					t.Fatal(err)
				}
				if _, err = tx.ExecContext(ctx, `SELECT table_name FROM lake_admission.field_value_shards WHERE namespace=$1 FOR UPDATE`, a.namespace); err != nil {
					t.Fatal(err)
				}
				if err = a.rebaseFieldValuePeers(ctx, tx, "publisher", cut.Table, occ, posting, post); err != nil {
					t.Fatal(err)
				}
				if err = tx.Commit(); err != nil {
					t.Fatal(err)
				}
			}
			publish()
			if err = holder.Rollback(); err != nil {
				t.Fatal(err)
			}
			check := func(scope, derived, posting string) {
				t.Helper()
				var ok bool
				if err := db.QueryRowContext(ctx, `SELECT derived_snapshot=$3 AND posting_snapshot=$4 AND derived_content_revision='21' AND posting_content_revision='31' FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scope, derived, posting).Scan(&ok); err != nil || !ok {
					t.Fatalf("wanted physical %s/%s with unchanged content: %v", derived, posting, err)
				}
			}
			check(busy, "21", "31")
			check(scopeKey(peer), "22", "32")
			for _, s := range []struct {
				table string
				old   int64
			}{{cut.Table, 21}, {posting, 31}} {
				gen, cuts, err := a.freezeFieldValueReclaim(ctx, s.table, true)
				if err != nil || len(cuts) != 2 || cuts[0].SnapshotID != s.old || cuts[1].SnapshotID != s.old+1 {
					t.Fatal("unprotected cut", cuts, err)
				}
				a.unfreezeFieldValueReclaim(s.table, gen, false)
			}
			publish()
			check(busy, "22", "32")
		})
	}
}
