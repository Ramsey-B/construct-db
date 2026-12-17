package lakerecords

import (
	"context"
	"errors"
	"testing"
	"time"

	"jsonstorage/internal/fieldvalue"
)

// A point capture must not sweep other collections sharing its physical table.
// An unrelated expired pin is locked deliberately: the old shard-wide DELETE
// waits for it, whereas collection-local cleanup has no reason to touch it.
func TestFieldValueCaptureCollectionLocalCleanup(t *testing.T) {
	for _, posting := range []bool{false, true} {
		name := "occurrences"
		if posting {
			name = "postings"
		}
		t.Run(name, func(t *testing.T) {
			ctx, a, held := countControlFixture(t)
			other := countSharedCollection(t, ctx, a, held, "unrelated")
			capture := a.CaptureFieldValueCut
			if posting {
				if _, err := a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work
SET posting_table_name=derived_table_name,posting_table_uuid=derived_table_uuid,posting_snapshot=derived_snapshot
WHERE namespace=$1`, a.namespace); err != nil {
					t.Fatal(err)
				}
				capture = a.CaptureFieldValuePostingCut
			}
			load := func(context.Context, string) (TableSnapshot, error) { return held.Snapshot, nil }
			execution, err := a.beginFieldValueUse(ctx, held)
			if err != nil {
				t.Fatal(err)
			}
			if err = a.ReleaseFieldValueCut(ctx, held); err != nil {
				t.Fatal(err)
			}
			unused, err := capture(ctx, held.Coverage.Scope, load)
			if err != nil {
				t.Fatal(err)
			}
			for _, cut := range []FieldValueCut{unused, other} {
				if err = a.ReleaseFieldValueCut(ctx, cut); err != nil {
					t.Fatal(err)
				}
			}
			lock, err := a.control.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Rollback()
			var token string
			if err = lock.QueryRowContext(ctx, `SELECT token FROM lake_admission.field_value_pins
WHERE namespace=$1 AND token=$2 FOR UPDATE`, a.namespace, other.token).Scan(&token); err != nil {
				t.Fatal(err)
			}
			pointCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			fresh, err := capture(pointCtx, held.Coverage.Scope, load)
			cancel()
			if err != nil {
				t.Fatal("point capture blocked on an unrelated pin", err)
			}
			if err = lock.Rollback(); err != nil {
				t.Fatal(err)
			}
			present := func(cut FieldValueCut) bool {
				t.Helper()
				var found bool
				if err := a.control.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM lake_admission.field_value_pins
WHERE namespace=$1 AND token=$2)`, a.namespace, cut.token).Scan(&found); err != nil {
					t.Fatal(err)
				}
				return found
			}
			if !present(held) || !present(other) || !present(fresh) || present(unused) {
				t.Fatal("cleanup lost an active use, touched another collection, or retained an unused local pin")
			}
			if err = a.finishFieldValueUse(held, execution); err != nil {
				t.Fatal(err)
			}
			if _, err = capture(ctx, held.Coverage.Scope, load); err != nil || present(held) {
				t.Fatal("completed use not reclaimed by next local capture", err)
			}
			// The computed scope key is a lookup accelerator, not authority to
			// skip checking the caller's exact tenant and collection identity.
			if _, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET tenant='different-tenant'
WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(fieldValueScope(held.Coverage.Scope))); err != nil {
				t.Fatal(err)
			}
			if _, err = capture(ctx, held.Coverage.Scope, load); !errors.Is(err, fieldvalue.ErrIncompleteCoverage) {
				t.Fatal("scope-key lookup skipped exact identity validation", err)
			}
		})
	}
}
