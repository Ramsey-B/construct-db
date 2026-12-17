package lakerecords

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

func batchingControl(t *testing.T) (context.Context, *Admission, jsonprofile.Collection) {
	t.Helper()
	ctx, a, cut := countControlFixture(t)
	if err := a.ReleaseFieldValueCut(ctx, cut); err != nil {
		t.Fatal(err)
	}
	a.store.limits = jsonprofile.DefaultLimits()
	a, err := a.WithPublicationBatchWindow(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, a, fieldValueScope(cut.Coverage.Scope)
}

func batchingWrite(t *testing.T, ctx context.Context, a *Admission, c jsonprofile.Collection, id string, raw []byte) Write {
	t.Helper()
	key := jsonprofile.RecordKey{Collection: c, RecordID: id}
	op, err := a.IssueOperation(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	return Write{Key: key, OperationID: op, Raw: raw}
}

func batchingReady(t *testing.T, ctx context.Context, a *Admission, c jsonprofile.Collection) time.Time {
	t.Helper()
	var at time.Time
	if err := a.control.QueryRowContext(ctx, `SELECT ready_at FROM lake_admission.collections WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func TestPublicationBatchingBoundedAndDurable(t *testing.T) {
	ctx, a, c := batchingControl(t)
	first := batchingWrite(t, ctx, a, c, "first", []byte(`{"v":1}`))
	if _, err := a.Submit(ctx, []Write{first}); err != nil {
		t.Fatal(err)
	}
	var bounded bool
	if err := a.control.QueryRowContext(ctx, `SELECT c.ready_at>=r.created_at AND c.ready_at<=r.created_at+interval '1100 milliseconds'
FROM lake_admission.collections c JOIN lake_admission.receipts r USING(namespace,scope)
WHERE c.namespace=$1 AND c.scope=$2`, a.namespace, scopeKey(c)).Scan(&bounded); err != nil || !bounded {
		t.Fatal("first admission window", bounded, err)
	}
	deadline := batchingReady(t, ctx, a, c)
	second := batchingWrite(t, ctx, a, c, "second", []byte(`{"v":2}`))
	if _, err := a.Submit(ctx, []Write{second}); err != nil {
		t.Fatal(err)
	}
	if got := batchingReady(t, ctx, a, c); !got.Equal(deadline) {
		t.Fatal("later arrival extended the window", deadline, got)
	}
	// Persisted scheduling survives replacement of the in-memory admission owner.
	restarted, err := NewAdmission(a.control, a.store, a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if got := batchingReady(t, ctx, restarted, c); !got.Equal(deadline) {
		t.Fatal("restart lost the window")
	}
	// Advance only this disposable fixture's scheduling clock; no wall-time race.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp()+interval '1 hour' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := restarted.claim(ctx); err != nil || found {
		t.Fatal("claimed before due", found, err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	w, found, err := restarted.claim(ctx)
	if err != nil || !found || len(w.mutations) != 2 {
		t.Fatal("due writes not coalesced", found, len(w.mutations), err)
	}
	defer restarted.finishMutationUse(w.scope, w.use)
	if w.mutations[0].OperationID != first.OperationID || w.mutations[1].OperationID != second.OperationID {
		t.Fatal("membership order changed")
	}
}

func TestPublicationBatchingFlushesFullBatches(t *testing.T) {
	for _, kind := range []string{"records", "bytes"} {
		t.Run(kind, func(t *testing.T) {
			ctx, a, c := batchingControl(t)
			raw := []byte(`{}`)
			if kind == "bytes" {
				raw = []byte(`{"payload":"` + strings.Repeat("x", 512<<10) + `"}`)
			}
			first := batchingWrite(t, ctx, a, c, "first", raw)
			if _, err := a.Submit(ctx, []Write{first}); err != nil {
				t.Fatal(err)
			}
			_, err := a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp()+interval '1 hour' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
			if err != nil {
				t.Fatal(err)
			}
			remaining := MaxBatchRecords - 1
			if kind == "bytes" {
				remaining = 16
			}
			for start := 0; start < remaining; {
				n := min(8, remaining-start)
				var input []Write
				for i := 0; i < n; i++ {
					input = append(input, batchingWrite(t, ctx, a, c, fmt.Sprintf("id-%03d", start+i), raw))
				}
				if _, err := a.Submit(ctx, input); err != nil {
					t.Fatal(err)
				}
				start += n
			}
			var due bool
			if err := a.control.QueryRowContext(ctx, `SELECT ready_at<=clock_timestamp() FROM lake_admission.collections WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c)).Scan(&due); err != nil || !due {
				t.Fatal("full batch still delayed", due, err)
			}
			w, found, err := a.claim(ctx)
			if err != nil || !found || len(w.mutations) < 1 || len(w.mutations) > MaxBatchRecords || w.bytes > MaxBatchInputBytes {
				t.Fatal("full batch claim", found, len(w.mutations), w.bytes, err)
			}
			defer a.finishMutationUse(w.scope, w.use)
		})
	}
}

func TestPublicationBatchingKeepsActiveRetryAndReceipts(t *testing.T) {
	ctx, a, c := batchingControl(t)
	first := batchingWrite(t, ctx, a, c, "first", []byte(`{"v":1}`))
	r, err := a.Submit(ctx, []Write{first})
	if err != nil {
		t.Fatal(err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	w, found, err := a.claim(ctx)
	if err != nil || !found {
		t.Fatal(found, err)
	}
	defer a.finishMutationUse(w.scope, w.use)
	// Model an unknown-outcome retry that remains throttled. A full queue and a
	// replacement of the same record cannot alter the already frozen batch.
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at=clock_timestamp()+interval '1 hour' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	backoff := batchingReady(t, ctx, a, c)
	var later []Write
	for i := 0; i < MaxBatchRecords; i++ {
		later = append(later, batchingWrite(t, ctx, a, c, fmt.Sprintf("later-%d", i), []byte(`{}`)))
	}
	if _, err = a.Submit(ctx, later); err != nil {
		t.Fatal(err)
	}
	replacement := batchingWrite(t, ctx, a, c, "first", []byte(`{"v":2}`))
	if got, err := a.Submit(ctx, []Write{replacement}); err != nil || got[0].Revision != 2 {
		t.Fatal("replacement revision", got, err)
	}
	got, err := a.Submit(ctx, []Write{first})
	if err != nil || len(got) != 1 || !got[0].ExpiresAt.Equal(r[0].ExpiresAt) {
		t.Fatal("receipt replay changed", got, err)
	}
	// PostgreSQL may scan the same instant in a different time.Location.
	replayed := got[0]
	replayed.ExpiresAt = r[0].ExpiresAt
	if replayed != r[0] {
		t.Fatal("receipt replay fields changed", got, r)
	}
	changed := first
	changed.Raw = []byte(`{"v":3}`)
	if _, err := a.Submit(ctx, []Write{changed}); !errors.Is(err, ErrConflict) {
		t.Fatal("changed replay accepted", err)
	}
	if got := batchingReady(t, ctx, a, c); !got.Equal(backoff) {
		t.Fatal("new work bypassed active retry backoff")
	}
	restarted, err := NewAdmission(a.control, a.store, a.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := restarted.claim(ctx); err != nil || found {
		t.Fatal("active backoff bypassed", found, err)
	}
	_, err = a.control.ExecContext(ctx, `UPDATE lake_admission.collections SET ready_at='-infinity' WHERE namespace=$1 AND scope=$2`, a.namespace, scopeKey(c))
	if err != nil {
		t.Fatal(err)
	}
	retry, found, err := restarted.claim(ctx)
	if err != nil || !found || retry.batch != w.batch || !reflect.DeepEqual(retry.seqs, w.seqs) || len(retry.mutations) != 1 || retry.mutations[0].OperationID != first.OperationID {
		t.Fatal("retry membership changed", found, retry.batch, retry.seqs, err)
	}
	defer restarted.finishMutationUse(retry.scope, retry.use)
}
