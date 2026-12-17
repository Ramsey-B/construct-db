package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

func newQueueWrite(t *testing.T, a *lakerecords.Admission, c jsonprofile.Collection, id, raw string) lakerecords.Write {
	w := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: id}, Raw: []byte(raw)}
	w.OperationID = issueOperation(t, a, w.Key)
	return w
}

func publishQueue(t *testing.T, a *lakerecords.Admission, writes ...lakerecords.Write) []lakerecords.Receipt {
	t.Helper()
	ctx := context.Background()
	if _, err := a.Submit(ctx, writes); err != nil {
		t.Fatal(err)
	}
	if worked, err := a.Step(ctx); err != nil || !worked {
		t.Fatalf("publication: %v %v", worked, err)
	}
	out := make([]lakerecords.Receipt, len(writes))
	for i, w := range writes {
		r, err := a.Receipt(ctx, w.Key, w.OperationID)
		if err != nil || !r.Complete {
			t.Fatalf("completion: %+v %v", r, err)
		}
		out[i] = r
	}
	return out
}

func waitUntil(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition did not become true within ten seconds")
}

func TestLakeAdmissionRetention(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	namespace, db, s, a, c := queueFixture(t)
	p := lakerecords.DefaultAdmissionPolicy()
	p.Receipts = 2
	p.PendingRecords = 2
	p.ReceiptTTL = 3 * time.Second
	p.CleanupBatch = 1
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	first := newQueueWrite(t, a, c, "id", `{"version":1}`)
	second := newQueueWrite(t, a, c, "other", `{}`)
	receipts := publishQueue(t, a, first, second)
	third := newQueueWrite(t, a, c, "third", `{}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{third}); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatalf("receipt cap: %v", err)
	}
	// Lowering caps preserves accepted history and retries. Raising policy must
	// not silently shorten already issued token lifetimes.
	p.Receipts = 1
	p.PendingRecords = 1
	p.ReceiptTTL = time.Second
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	if r, err := a.Submit(ctx, []lakerecords.Write{first}); err != nil || !r[0].ExpiresAt.Equal(receipts[0].ExpiresAt) {
		t.Fatalf("policy change broke retry: %+v %v", r, err)
	}
	waitUntil(t, func() bool {
		var expired bool
		if err := db.QueryRow(`SELECT clock_timestamp()>$1`, receipts[1].ExpiresAt).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		return expired
	})
	if n, err := a.RetireReceipts(ctx); err != nil || n != 1 {
		t.Fatalf("bounded cleanup: %d %v", n, err)
	}
	startQueueWorker(t, a)
	waitUntil(t, func() bool {
		var n int
		if err := db.QueryRow(`SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, namespace).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 0
	})
	waitUntil(t, func() bool {
		_, err := a.Receipt(ctx, third.Key, third.OperationID)
		return errors.Is(err, lakerecords.ErrExpired)
	})
	for _, w := range []lakerecords.Write{first, second, third} {
		if _, err := a.Submit(ctx, []lakerecords.Write{w}); !errors.Is(err, lakerecords.ErrExpired) {
			t.Fatalf("expired retry admitted: %v", err)
		}
		if _, err := a.Receipt(ctx, w.Key, w.OperationID); !errors.Is(err, lakerecords.ErrExpired) {
			t.Fatalf("expired lookup: %v", err)
		}
	}
	// Prove automatic reclamation supports more lifetime writes than its cap.
	p.ReceiptTTL = 3 * time.Second
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	deletion := newQueueWrite(t, a, c, "id", `{}`)
	deletion.Delete = true
	deletion.Raw = nil
	if _, err := a.Submit(ctx, []lakerecords.Write{deletion}); err != nil {
		t.Fatal(err)
	}
	waitReceipt(t, a, deletion, 2)
	waitUntil(t, func() bool {
		var n int
		if err := db.QueryRow(`SELECT receipts FROM lake_admission.collections WHERE namespace=$1`, namespace).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 0
	})
	if _, err := a.Submit(ctx, []lakerecords.Write{first}); !errors.Is(err, lakerecords.ErrExpired) {
		t.Fatal("expired retry resurrected deletion")
	}
	if _, err := s.Get(ctx, first.Key); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatal("deleted raw resurrected")
	}
	recreate := newQueueWrite(t, a, c, "id", `{"version":3}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{recreate}); err != nil {
		t.Fatal(err)
	}
	waitReceipt(t, a, recreate, 3)
	got, err := s.Get(ctx, recreate.Key)
	if err != nil || got.Revision != 3 || !bytes.Equal(got.Raw, recreate.Raw) {
		t.Fatalf("revision authority lost with receipts: %+v %v", got, err)
	}
	// Model clock rollback after a prior cleanup watermark was committed.
	future := newQueueWrite(t, a, c, "never-admitted", `{}`)
	if _, err = db.Exec(`UPDATE lake_admission.policy SET retired_before=clock_timestamp()+interval '1 hour' WHERE namespace=$1`, namespace); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Submit(ctx, []lakerecords.Write{future}); !errors.Is(err, lakerecords.ErrExpired) {
		t.Fatalf("rollback revived token: %v", err)
	}
	t.Logf("bounded + automatic expiry replenishes capacity; retired retry cannot resurrect deletion or reset revisions; durable watermark rejects rollback; namespace=%s", namespace)
}

func TestLakeAdmissionExpiredPending(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	namespace, db, s, a, c := queueFixture(t)
	p := lakerecords.DefaultAdmissionPolicy()
	p.ReceiptTTL = time.Second
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	w := newQueueWrite(t, a, c, "pending", `{"accepted":true}`)
	r, err := a.Submit(ctx, []lakerecords.Write{w})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, func() bool {
		var expired bool
		if err := db.QueryRow(`SELECT clock_timestamp()>$1`, r[0].ExpiresAt).Scan(&expired); err != nil {
			t.Fatal(err)
		}
		return expired
	})
	if n, err := a.RetireReceipts(ctx); err != nil || n != 0 {
		t.Fatalf("pending retired: %d %v", n, err)
	}
	if _, err := a.Submit(ctx, []lakerecords.Write{w}); !errors.Is(err, lakerecords.ErrExpired) {
		t.Fatalf("expired admission: %v", err)
	}
	if r, err := a.Receipt(ctx, w.Key, w.OperationID); err != nil || r.Complete {
		t.Fatalf("pending receipt lost: %+v %v", r, err)
	}
	// New authority instance resumes accepted work even after retry expiry.
	fresh, _ := lakerecords.NewAdmission(db, s, namespace)
	if worked, err := fresh.Step(ctx); err != nil || !worked {
		t.Fatalf("expired pending recovery: %v %v", worked, err)
	}
	if r, err := fresh.Receipt(ctx, w.Key, w.OperationID); err != nil || !r.Complete {
		t.Fatalf("expired completion: %+v %v", r, err)
	}
	if n, err := fresh.RetireReceipts(ctx); err != nil || n != 1 {
		t.Fatalf("completed expiry: %d %v", n, err)
	}
	if got, err := s.Get(ctx, w.Key); err != nil || !bytes.Equal(got.Raw, w.Raw) {
		t.Fatalf("accepted payload lost: %v", err)
	}
	t.Log("expired pending receipt survives; reconstructed worker publishes original bytes before cleanup")
}

func TestLakeAdmissionNoop(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	namespace, _, s, a, c := queueFixture(t)
	first := newQueueWrite(t, a, c, "id", " {\"x\":1} \n")
	other := newQueueWrite(t, a, c, "other", `{"x":2}`)
	publishQueue(t, a, first, other)
	initial := batchState(t, namespace)
	same := first
	same.OperationID = issueOperation(t, a, same.Key)
	r := publishQueue(t, a, same)[0]
	if r.Revision != 2 || r.PayloadRevision != 1 || !r.Unchanged {
		t.Fatalf("no-op receipt: %+v", r)
	}
	if batchState(t, namespace).snapshot != initial.snapshot {
		t.Fatal("identical bytes generated lake snapshot")
	}
	// Only the other record changes in this mixed batch. All results must verify.
	same.OperationID = issueOperation(t, a, same.Key)
	other.OperationID = issueOperation(t, a, other.Key)
	other.Raw = []byte(`{"x":3}`)
	results := publishQueue(t, a, same, other)
	if !results[0].Unchanged || results[0].Revision != 3 || results[0].PayloadRevision != 1 || results[1].Unchanged || results[1].PayloadRevision != 2 {
		t.Fatalf("mixed plan: %+v", results)
	}
	// Logical revisions can now exceed physical revisions; future writes use the
	// latter as their lake CAS precondition, including whitespace-only changes.
	changed := same
	changed.OperationID = issueOperation(t, a, changed.Key)
	changed.Raw = []byte(`{"x":1}`)
	r = publishQueue(t, a, changed)[0]
	if r.Revision != 4 || r.PayloadRevision != 2 || r.Unchanged {
		t.Fatalf("changed successor after no-ops: %+v", r)
	}
	deleted := changed
	deleted.OperationID = issueOperation(t, a, deleted.Key)
	deleted.Delete = true
	deleted.Raw = nil
	r = publishQueue(t, a, deleted)[0]
	if r.Revision != 5 || r.PayloadRevision != 3 || r.Unchanged {
		t.Fatalf("delete: %+v", r)
	}
	before := batchState(t, namespace)
	deleted.OperationID = issueOperation(t, a, deleted.Key)
	r = publishQueue(t, a, deleted)[0]
	if r.Revision != 6 || r.PayloadRevision != 3 || !r.Unchanged || batchState(t, namespace).snapshot != before.snapshot {
		t.Fatalf("repeat delete wrote lake: %+v", r)
	}
	recreated := first
	recreated.OperationID = issueOperation(t, a, recreated.Key)
	r = publishQueue(t, a, recreated)[0]
	if r.Revision != 7 || r.PayloadRevision != 4 || r.Unchanged {
		t.Fatalf("recreation: %+v", r)
	}
	if got, err := s.Get(ctx, first.Key); err != nil || got.Revision != 4 || !bytes.Equal(got.Raw, first.Raw) || got.Profile.Source.Snapshot != "4" {
		t.Fatalf("physical result/profile: %+v %v", got, err)
	}
	for _, w := range []lakerecords.Write{first, same, changed, deleted} {
		if r, err := a.Submit(ctx, []lakerecords.Write{w}); err != nil || !r[0].Complete {
			t.Fatalf("historical retry: %+v %v", r, err)
		}
	}
	t.Logf("exact-byte no-op and repeated deletion add zero snapshots; mixed batch, whitespace change, historical retry, delete/recreate preserve logical/physical revisions; namespace=%s", namespace)
}

func TestLakeAdmissionPolicyAndTokens(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	namespace, db, _, a, c := queueFixture(t)
	p := lakerecords.DefaultAdmissionPolicy()
	p.PendingRecords = 1
	p.PendingBytes = 2048
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	first := newQueueWrite(t, a, c, "one", `{}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{first}); err != nil {
		t.Fatal(err)
	}
	second := newQueueWrite(t, a, c, "two", `{}`)
	if _, err := a.Submit(ctx, []lakerecords.Write{second}); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatalf("configured count: %v", err)
	}
	p.PendingRecords = 1000
	p.Receipts = 20000
	p.PendingBytes = 32 << 20
	if err := a.Configure(ctx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Submit(ctx, []lakerecords.Write{second}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		bad := newQueueWrite(t, a, c, fmt.Sprint("invalid-", i), `{}`)
		switch i {
		case 0:
			bad.OperationID = "opaque-client-id"
		case 1:
			bad.OperationID += "a"
		case 2:
			bad.OperationID = first.OperationID
		}
		if _, err := a.Submit(ctx, []lakerecords.Write{bad}); !errors.Is(err, lakerecords.ErrInvalidOperation) {
			t.Fatalf("invalid token persisted: %v", err)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, namespace).Scan(&n); err != nil || n != 2 {
		t.Fatalf("rejected token left history: %d %v", n, err)
	}
	if err := a.Init(ctx); err != nil {
		t.Fatal(err)
	} // Migration and secret are stable.
	if r, err := a.Submit(ctx, []lakerecords.Write{first}); err != nil || r[0].Revision != 1 {
		t.Fatalf("reinit broke token: %+v %v", r, err)
	}
	// Exceed the old hard-coded pending count on the same collection. Merely
	// accepting a larger policy does not prove the SQL ceiling was removed.
	for start := 2; start < 257; {
		writes := make([]lakerecords.Write, 0, 128)
		for len(writes) < 128 && start < 257 {
			writes = append(writes, newQueueWrite(t, a, c, fmt.Sprint("raised-", start), `{}`))
			start++
		}
		if _, err := a.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.QueryRow(`SELECT pending FROM lake_admission.collections WHERE namespace=$1`, namespace).Scan(&n); err != nil || n != 257 {
		t.Fatalf("old hard ceiling persists: %d %v", n, err)
	}
	t.Log("durable configurable limits; invalid/cross-key tokens leave no receipt; idempotent initialization preserves token secret")
}

// Operates on a retained, completed pre-token qualification namespace. It does
// not erase history or rewrite raw data; new work is a verified exact-byte no-op.
func TestLakeAdmissionLegacyMigration(t *testing.T) {
	namespace := os.Getenv("LAKE_ADMISSION_LEGACY")
	if os.Getenv("LAKE_INTEGRATION") != "1" || namespace == "" {
		t.Skip("explicit retained legacy namespace only")
	}
	ctx := context.Background()
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(namespace), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}
	old := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "record-0"}, OperationID: "first", Raw: []byte(" {\"value\":0,\"big\":9007199254740993} \n")}
	r, err := a.Submit(ctx, []lakerecords.Write{old})
	if err != nil || !r[0].Complete || r[0].Revision != 1 || !r[0].ExpiresAt.IsZero() {
		t.Fatalf("legacy receipt replay: %+v %v", r, err)
	}
	head, err := s.Get(ctx, old.Key)
	if err != nil {
		t.Fatal(err)
	}
	before := batchState(t, namespace)
	same := newQueueWrite(t, a, c, old.Key.RecordID, string(head.Raw))
	r = publishQueue(t, a, same)
	if !r[0].Unchanged || r[0].PayloadRevision != head.Revision || r[0].Revision <= head.Revision || batchState(t, namespace).snapshot != before.snapshot {
		t.Fatalf("legacy head migration: %+v", r)
	}
	if n, err := a.RetireReceipts(ctx); err != nil || n != 0 {
		t.Fatalf("legacy history was expired: %d %v", n, err)
	}
	t.Log("legacy opaque replay preserved; migrated logical/physical heads support new no-op without rewriting the retained lake")
}

func TestLakeAdmissionNoopRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, mixed := range []bool{false, true} {
		t.Run(fmt.Sprint("mixed=", mixed), func(t *testing.T) {
			ctx := context.Background()
			namespace, db, s, a, c := queueFixture(t)
			first := newQueueWrite(t, a, c, "same", `{"x":1}`)
			other := newQueueWrite(t, a, c, "changed", `{"x":2}`)
			publishQueue(t, a, first, other)
			first.OperationID = issueOperation(t, a, first.Key)
			writes := []lakerecords.Write{first}
			if mixed {
				other.OperationID = issueOperation(t, a, other.Key)
				other.Raw = []byte(`{"x":3}`)
				writes = append(writes, other)
			}
			if _, err := a.Submit(ctx, writes); err != nil {
				t.Fatal(err)
			}
			failVerification := false
			faultContext := lakerecords.WithPublicationObserver(ctx, func(event lakerecords.PublicationEvent) {
				if event.Started && event.Phase == "heads.open" {
					failVerification = true
				}
			})
			open := recordOpener(namespace)
			faulty, _ := lakerecords.New(func(ctx context.Context) (*sql.DB, error) {
				if failVerification {
					return nil, errors.New("injected whole-batch verification outage")
				}
				return open(ctx)
			}, "lake", "generic")
			failed, _ := lakerecords.NewAdmission(db, faulty, namespace)
			if worked, err := failed.Step(faultContext); !worked || !failVerification || !errors.Is(err, lakerecords.ErrUnknown) {
				t.Fatalf("unverified no-op acknowledged: worked=%v injected=%v err=%v", worked, failVerification, err)
			}
			for _, w := range writes {
				if r, err := a.Receipt(ctx, w.Key, w.OperationID); err != nil || r.Complete {
					t.Fatalf("partial acknowledgment: %+v %v", r, err)
				}
			}
			before := batchState(t, namespace)
			fresh, _ := lakerecords.NewAdmission(db, s, namespace)
			startQueueWorker(t, fresh)
			for _, w := range writes {
				waitReceipt(t, fresh, w, 2)
			}
			if batchState(t, namespace).snapshot != before.snapshot {
				t.Fatal("recovery rewrote a frozen no-op/mixed plan")
			}
			if r, err := fresh.Receipt(ctx, first.Key, first.OperationID); err != nil || !r.Unchanged || r.PayloadRevision != 1 {
				t.Fatalf("no-op plan lost: %+v %v", r, err)
			}
			if mixed {
				if r, err := fresh.Receipt(ctx, other.Key, other.OperationID); err != nil || r.Unchanged || r.PayloadRevision != 2 {
					t.Fatalf("committed change reclassified as no-op: %+v %v", r, err)
				}
			}
			t.Log("verification failure acknowledges nothing; new worker reuses durable plan without another lake snapshot")
		})
	}
}
