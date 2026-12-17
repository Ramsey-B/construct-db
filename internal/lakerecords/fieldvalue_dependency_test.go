package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/schemacatalog"
)

func TestFieldValueSchemaReadyWakeup(t *testing.T) {
	for _, mode := range []string{"release-before-publication", "publication-before-release", "concurrent", "failed-refresh", "other-error", "commit-rollback", "stale-attempt", "before-open", "expired-before-open"} {
		t.Run(mode, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t)
			c := fieldValueScope(cut.Coverage.Scope)
			reader, err := NewQueryReader(a, func(context.Context, string) (TableSnapshot, error) {
				return TableSnapshot{}, errors.New("no bucket reads allowed")
			}, QueryReaderOptions{ProtectCuts: true})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			s, err := NewSchemaSource(reader)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = s.AdoptRefresh(ctx, "", 16); err != nil {
				t.Fatal(err)
			}
			if _, err = a.adoptFieldValueWork(ctx, "", 16); err != nil {
				t.Fatal(err)
			}
			schema, found, err := s.ClaimRefresh(ctx, false)
			if err != nil || !found {
				t.Fatal(found, err)
			}
			work, found, err := a.claimFieldValueWork(ctx)
			// Initial scheduling is not the wakeup assertion below. SKIP LOCKED
			// may yield no claim during another control transaction; wait boundedly
			// for setup, but keep post-publication wakeup checks immediate.
			setupDeadline := time.Now().Add(time.Second)
			for err == nil && !found && time.Now().Before(setupDeadline) {
				time.Sleep(10 * time.Millisecond)
				work, found, err = a.claimFieldValueWork(ctx)
			}
			if err != nil || !found || work.SchemaReadyEpoch != 0 || !work.SchemaPending {
				t.Fatal(work, found, err)
			}
			// A second scope's parked retry must not be woken by this completion.
			other := c
			other.CollectionID = "unrelated"
			if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.collections(namespace,scope,tenant,collection) VALUES($1,$2,$3,$4);
`, a.namespace, scopeKey(other), other.TenantID, other.CollectionID); err != nil {
				t.Fatal(err)
			}
			if _, err = a.control.ExecContext(ctx, `INSERT INTO lake_admission.field_value_work(namespace,scope,schema_waiting,ready_at) VALUES($1,$2,true,clock_timestamp()+interval '1 minute')`, a.namespace, scopeKey(other)); err != nil {
				t.Fatal(err)
			}
			release := func() error {
				return a.releaseFieldValueFailure(ctx, work, errors.Join(errors.New("enrollment"), schemacatalog.ErrNotReady))
			}
			finish := func() error { return s.FinishRefresh(ctx, schema, true, 0) }
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			switch mode {
			case "before-open", "expired-before-open":
				must(a.waitForFieldSchema(ctx, work, 10*time.Second))
				if _, found, err := a.claimFieldValueWork(ctx); err != nil || found {
					t.Fatal("premature claim", found, err)
				}
				if mode == "expired-before-open" {
					_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.field_value_work SET ready_at=clock_timestamp() WHERE namespace=$1 AND scope=$2`, a.namespace, work.Scope)
					must(err)
					next, found, err := a.claimFieldValueWork(ctx)
					if err != nil || !found || next.Scope != work.Scope || next.SchemaPending || next.Generation != work.Generation {
						t.Fatal("fallback deferred twice", next, found, err)
					}
					return
				}
				must(finish())
			case "publication-before-release":
				must(finish())
				if _, found, err := a.claimFieldValueWork(ctx); err != nil || found {
					t.Fatal("completion stole active lease", found, err)
				}
				must(release())
			case "concurrent":
				done := make(chan error, 2)
				go func() { done <- finish() }()
				go func() { done <- release() }()
				must(<-done)
				must(<-done)
			case "failed-refresh":
				must(release())
				must(s.FinishRefresh(ctx, schema, false, time.Second))
			case "other-error":
				must(a.releaseFieldValueFailure(ctx, work, errors.New("storage failure")))
				must(finish())
			case "commit-rollback":
				must(release())
				fault := fmt.Sprintf("fv_wake_fault_%d", time.Now().UnixNano())
				_, err = a.control.ExecContext(ctx, "CREATE FUNCTION lake_admission."+fault+"() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'schema completion commit fault'; END $$; CREATE CONSTRAINT TRIGGER "+fault+" AFTER UPDATE ON lake_admission.schema_work DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.namespace='"+a.namespace+"') EXECUTE FUNCTION lake_admission."+fault+"()")
				must(err)
				defer func() {
					_, err := a.control.ExecContext(context.Background(), "DROP TRIGGER "+fault+" ON lake_admission.schema_work; DROP FUNCTION lake_admission."+fault+"()")
					if err != nil {
						t.Error(err)
					}
				}()
				if err = finish(); err == nil {
					t.Fatal("commit failure not injected")
				}
			default:
				must(release())
				if _, found, err := a.claimFieldValueWork(ctx); err != nil || found {
					t.Fatal("unready dependency hot-polled", found, err)
				}
				must(finish())
			}
			var epoch int64
			var waiting, due bool
			must(a.control.QueryRowContext(ctx, `SELECT schema_ready_epoch,schema_waiting,ready_at<=clock_timestamp() FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&epoch, &waiting, &due))
			wantReady := mode != "failed-refresh" && mode != "other-error" && mode != "commit-rollback"
			wantEpoch := int64(1)
			if mode == "failed-refresh" || mode == "commit-rollback" {
				wantEpoch = 0
			}
			if epoch != wantEpoch || due != wantReady || waiting != (wantEpoch == 0) {
				t.Fatalf("epoch=%d waiting=%v due=%v", epoch, waiting, due)
			}
			var otherEpoch int64
			var otherWaiting, otherDue bool
			must(a.control.QueryRowContext(ctx, `SELECT schema_ready_epoch,schema_waiting,ready_at<=clock_timestamp() FROM lake_admission.field_value_work WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(other)).Scan(&otherEpoch, &otherWaiting, &otherDue))
			if otherEpoch != 0 || !otherWaiting || otherDue {
				t.Fatal("unrelated scope was changed")
			}
			if wantReady {
				// A reconstructed scheduler has no in-memory notification to rely on.
				restarted := &Admission{control: a.control, store: a.store, namespace: a.namespace}
				next, found, err := restarted.claimFieldValueWork(ctx)
				if err != nil || !found || next.Attempt != work.Attempt+1 || next.SchemaReadyEpoch != 1 {
					t.Fatal("wake not durable", next, found, err)
				}
				if mode == "stale-attempt" && !errors.Is(release(), ErrConflict) {
					t.Fatal("stale attempt reset current lease")
				}
			}
		})
	}
}
