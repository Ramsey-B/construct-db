package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

// Simulate rollback of the issuing DB clock without changing host/container
// time. This is a NEW isolated namespace with no retired receipts: temporarily
// advance its policy floor for issuance, then restore its initial -infinity.
// Production code must never lower an actual retirement watermark.
func TestLakeAdmissionClockRollback(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, db, _, a, c := queueFixture(t)
	ctx := context.Background()
	future := func(id string, delay time.Duration) lakerecords.Write {
		if _, err := db.ExecContext(ctx, `UPDATE lake_admission.policy SET retired_before=clock_timestamp()+$2::bigint*interval '1 microsecond' WHERE namespace=$1`, warehouse, delay.Microseconds()); err != nil {
			t.Fatal(err)
		}
		w := newQueueWrite(t, a, c, id, `{"value":1}`)
		if _, err := db.ExecContext(ctx, `UPDATE lake_admission.policy SET retired_before='-infinity' WHERE namespace=$1`, warehouse); err != nil {
			t.Fatal(err)
		}
		return w
	}
	w := future("rollback", 400*time.Millisecond)
	done := make(chan error, 1)
	go func() { _, err := a.Submit(ctx, []lakerecords.Write{w}); done <- err }()
	// Wait until the rejected transaction has released the collection lock and
	// the retry timer is active. The ordinary same-collection write must proceed.
	time.Sleep(40 * time.Millisecond)
	normal := newQueueWrite(t, a, c, "normal", `{}`)
	quick, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	_, err := a.Submit(quick, []lakerecords.Write{normal})
	cancel()
	if err != nil {
		t.Fatalf("clock wait held collection lock: %v", err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	first, err := a.Receipt(ctx, w.Key, w.OperationID)
	if err != nil || first.Revision != 1 || first.Complete {
		t.Fatalf("pending receipt: %+v %v", first, err)
	}
	if again, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil || len(again) != 1 || again[0].Revision != 1 {
		t.Fatalf("same token retry: %+v %v", again, err)
	}
	for i, delay := range []time.Duration{500 * time.Millisecond, 2 * time.Second} {
		bad := future(fmt.Sprint("bounded-", i), delay)
		submitCtx := ctx
		cancel := func() {}
		want := lakerecords.ErrInvalidOperation
		if i == 0 {
			submitCtx, cancel = context.WithTimeout(ctx, 20*time.Millisecond)
			want = context.DeadlineExceeded
		}
		_, err := a.Submit(submitCtx, []lakerecords.Write{bad})
		cancel()
		if !errors.Is(err, want) {
			t.Fatalf("bounded clock handling: got=%v want=%v", err, want)
		}
	}
	var n int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&n); err != nil || n != 2 {
		t.Fatalf("failed validation left receipts: n=%d err=%v", n, err)
	}
	t.Logf("same-token wait outside locks; no early acceptance, duplicate revision or receipt on cancellation/excessive rollback; namespace=%s", warehouse)
}
