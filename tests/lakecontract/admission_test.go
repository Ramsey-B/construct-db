package lakecontract

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Same PostgreSQL service, separate application database from the REST catalog.
// This fixture contains only synthetic credentials and no published host ports.
func queueControl(t *testing.T) *sql.DB {
	t.Helper()
	if dsn := os.Getenv("LAKE_TEST_CONTROL_DSN"); dsn != "" {
		db, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(6)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err = db.PingContext(ctx); err != nil {
			db.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	host := os.Getenv("LAKE_CONTROL_POSTGRES_HOST")
	if host == "" {
		host = "postgres"
	}
	port := os.Getenv("LAKE_CONTROL_POSTGRES_PORT")
	if port == "" {
		port = "5432"
	}
	admin, err := sql.Open("pgx", fmt.Sprintf("postgres://lake:lake-local-test@%s:%s/lake?sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	var exists bool
	err = admin.QueryRow("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname='lake_control')").Scan(&exists)
	if err == nil && !exists {
		_, err = admin.Exec("CREATE DATABASE lake_control")
	}
	admin.Close()
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", fmt.Sprintf("postgres://lake:lake-local-test@%s:%s/lake_control?sslmode=disable", host, port))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(6)
	t.Cleanup(func() { db.Close() })
	return db
}

func queueFixture(t *testing.T) (string, *sql.DB, *lakerecords.Store, *lakerecords.Admission, jsonprofile.Collection) {
	return queueFixtureConfigured(t, false, false)
}

func projectedQueueFixture(t *testing.T) (string, *sql.DB, *lakerecords.Store, *lakerecords.Admission, jsonprofile.Collection) {
	return queueFixtureConfigured(t, true, true)
}

func queueFixtureConfigured(t *testing.T, scalar, subtree bool) (string, *sql.DB, *lakerecords.Store, *lakerecords.Admission, jsonprofile.Collection) {
	t.Helper()
	warehouse := bootstrapLake(t)
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	if scalar {
		s, err = s.WithScalarProjections(16)
		if err != nil {
			t.Fatal(err)
		}
	}
	if subtree {
		s = s.WithSubtreeProjections()
	}
	s = projectionPublisherFixture(t, s, lakeTestBucketOrigin())
	s, err = s.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}
	if err = s.EnsureCollection(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	return warehouse, db, s, a, c
}

func startQueueWorker(t *testing.T, a *lakerecords.Admission) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx, 20*time.Millisecond, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(35 * time.Second):
			t.Error("worker failed to stop")
		}
	})
}

func issueOperation(t *testing.T, a *lakerecords.Admission, key jsonprofile.RecordKey) string {
	t.Helper()
	op, err := a.IssueOperation(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func waitReceipt(t *testing.T, a *lakerecords.Admission, w lakerecords.Write, want int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		r, err := a.Receipt(ctx, w.Key, w.OperationID)
		if err != nil {
			t.Fatal(err)
		}
		if r.Complete {
			if r.Revision != want {
				t.Fatalf("receipt revision %+v want %d", r, want)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("receipt never completed: %+v", r)
		case <-ticker.C:
		}
	}
}

func TestLakeAdmissionRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, s, a, c := queueFixture(t)
	writes := make([]lakerecords.Write, 32)
	for i := range writes {
		writes[i] = lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprint("record-", i)}, OperationID: "first", Raw: []byte(fmt.Sprintf(" {\"value\":%d,\"big\":9007199254740993} \n", i))}
		writes[i].OperationID = issueOperation(t, a, writes[i].Key)
	}
	initial, err := a.Submit(ctx, writes)
	if err != nil || len(initial) != 32 {
		t.Fatalf("admit: %v", err)
	}
	for _, r := range initial {
		if r.Complete || r.Revision != 1 {
			t.Fatalf("pending is not success: %+v", r)
		}
	}
	if _, err = s.Get(ctx, writes[0].Key); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatalf("unpublished record: %v", err)
	}
	// Queue successor operations before a worker starts. Repeated keys must not
	// share a batch or advance ahead of the durable predecessor.
	second := writes[0]
	second.OperationID = issueOperation(t, a, second.Key)
	second.Raw = []byte(`{"value":"replacement"}`)
	deletion := second
	deletion.OperationID = issueOperation(t, a, deletion.Key)
	deletion.Delete = true
	deletion.Raw = nil
	recreate := writes[0]
	recreate.OperationID = issueOperation(t, a, recreate.Key)
	recreate.Raw = []byte(`{"value":"recreated"}`)
	for i, w := range []lakerecords.Write{second, deletion, recreate} {
		r, e := a.Submit(ctx, []lakerecords.Write{w})
		if e != nil || r[0].Revision != int64(i+2) {
			t.Fatalf("ordered admission: %v %v", r, e)
		}
	}
	// Reconstruct the Go authority and let its loop discover work automatically.
	fresh, _ := lakerecords.NewAdmission(db, s, warehouse)
	startQueueWorker(t, fresh)
	waitReceipt(t, fresh, recreate, 4)
	for _, w := range writes[1:] {
		waitReceipt(t, fresh, w, 1)
	}
	got, err := s.Get(ctx, recreate.Key)
	if err != nil || got.Revision != 4 || !bytes.Equal(got.Raw, recreate.Raw) {
		t.Fatalf("ordered final data: %+v %v", got, err)
	}
	for _, old := range []lakerecords.Write{writes[0], second, deletion} {
		r, e := fresh.Submit(ctx, []lakerecords.Write{old})
		if e != nil || !r[0].Complete {
			t.Fatalf("historical retry: %v %v", r, e)
		}
	}
	changed := writes[0]
	changed.Raw = []byte(`{"forged":true}`)
	if _, err = fresh.Submit(ctx, []lakerecords.Write{changed}); !errors.Is(err, lakerecords.ErrConflict) {
		t.Fatalf("historical operation changed: %v", err)
	}
	got, err = s.Get(ctx, recreate.Key)
	if err != nil || got.Revision != 4 || !bytes.Equal(got.Raw, recreate.Raw) {
		t.Fatal("old retry changed current data")
	}
	var pending, retained int
	var payloadBytes int64
	if err = db.QueryRow(`SELECT count(*) FILTER(WHERE NOT complete),count(*) FILTER(WHERE raw IS NOT NULL),coalesce(sum(octet_length(raw)),0) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&pending, &retained, &payloadBytes); err != nil {
		t.Fatal(err)
	}
	if pending != 0 || retained != 0 || payloadBytes != 0 {
		t.Fatalf("pending payload not reclaimed: %d %d %d", pending, retained, payloadBytes)
	}
	state := batchState(t, warehouse)
	if state.snapshots != 4 {
		t.Fatalf("32 initial writes should batch; snapshots=%d", state.snapshots)
	}
	t.Logf("35 ordered operations, historical retries preserved, 4 lake snapshots, zero retained PostgreSQL raw payloads; namespace=%s", warehouse)
}

func TestLakeAdmissionCapacity(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	var first, last lakerecords.Write
	for group := 0; group < 2; group++ {
		writes := make([]lakerecords.Write, 128)
		for i := range writes {
			writes[i] = lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprint(group*128 + i)}, OperationID: "capacity", Raw: []byte(`{}`)}
			writes[i].OperationID = issueOperation(t, a, writes[i].Key)
		}
		if group == 0 {
			first = writes[0]
		}
		last = writes[len(writes)-1]
		if _, err := a.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
	}
	one := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "extra"}, OperationID: "capacity", Raw: []byte(`{}`)}
	one.OperationID = issueOperation(t, a, one.Key)
	if _, err := a.Submit(ctx, []lakerecords.Write{one}); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatalf("queue count limit: %v", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&count); err != nil || count != 256 {
		t.Fatalf("rejected request persisted: %d %v", count, err)
	}
	if r, err := a.Submit(ctx, []lakerecords.Write{first}); err != nil || r[0].Revision != 1 {
		t.Fatalf("retry at capacity: %v %v", r, err)
	}
	startQueueWorker(t, a)
	waitReceipt(t, a, last, 1)
	if _, err := a.Submit(ctx, []lakerecords.Write{one}); err != nil {
		t.Fatalf("capacity did not reopen: %v", err)
	}
	waitReceipt(t, a, one, 1)
	t.Log("256-record pending cap rejects atomically; historical retry still works; automatic worker releases capacity")
}

// This subprocess is intentionally killed by the parent after the catalog has
// committed but before the writer receives its response. No test-only production
// callback is required to simulate the crash boundary.
func TestLakeAdmissionWorkerProcess(t *testing.T) {
	namespace := os.Getenv("LAKE_ADMISSION_CHILD")
	if os.Getenv("LAKE_INTEGRATION") != "1" || namespace == "" {
		t.Skip("explicit worker child only")
	}
	db := queueControl(t)
	s, err := lakerecords.New(recordOpenerAt(namespace, os.Getenv("LAKE_ADMISSION_CATALOG")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Run(context.Background(), 20*time.Millisecond, nil); err != nil {
		t.Fatal(err)
	}
}

func TestLakeAdmissionProcessCrash(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, s, a, c := queueFixture(t)
	write := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "crash-record"}, OperationID: "survive-crash", Raw: []byte(" {\"crash\":true} \n")}
	write.OperationID = issueOperation(t, a, write.Key)
	if _, err := a.Submit(ctx, []lakerecords.Write{write}); err != nil {
		t.Fatal(err)
	}
	committed := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	endpoint := catalogProxy(t, nil, func(resp *http.Response) error {
		if resp.Request.Method == "POST" && strings.HasSuffix(resp.Request.URL.Path, "/transactions/commit") && resp.StatusCode == 200 {
			committed <- struct{}{}
			select {
			case <-release:
			case <-time.After(20 * time.Second):
			}
		}
		return nil
	})
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command(executable, "-test.run", "^TestLakeAdmissionWorkerProcess$", "-test.timeout", "60s")
	child.Env = append(os.Environ(), "LAKE_ADMISSION_CHILD="+warehouse, "LAKE_ADMISSION_CATALOG="+endpoint)
	var output bytes.Buffer
	child.Stdout = &output
	child.Stderr = &output
	if err = child.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	t.Cleanup(func() { unblock(); _ = child.Process.Kill() })
	select {
	case <-committed:
	case err = <-done:
		t.Fatalf("child exited before commit: %v %s", err, output.String())
	case <-time.After(20 * time.Second):
		t.Fatal("child never reached successful commit")
	}
	if err = child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-done:
		if err == nil {
			t.Fatal("worker was not killed")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not exit")
	}
	unblock()
	receipt, err := a.Receipt(ctx, write.Key, write.OperationID)
	if err != nil || receipt.Complete {
		t.Fatalf("crashed worker acknowledged completion: %+v %v", receipt, err)
	}
	before := batchState(t, warehouse)
	fresh, _ := lakerecords.NewAdmission(db, s, warehouse)
	startQueueWorker(t, fresh)
	waitReceipt(t, fresh, write, 1)
	after := batchState(t, warehouse)
	if after.snapshot != before.snapshot {
		t.Fatal("restart rewrote already committed operation")
	}
	record, err := s.Get(ctx, write.Key)
	if err != nil || !bytes.Equal(record.Raw, write.Raw) {
		t.Fatalf("crash recovery raw: %v", err)
	}
	t.Logf("worker SIGKILL after catalog success; fresh automatic worker completed receipt without a new snapshot; namespace=%s", warehouse)
}

func TestLakeAdmissionLateWorker(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	warehouse, db, s, a, c := queueFixture(t)
	first := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "ordered"}, OperationID: "older", Raw: []byte(`{"version":1}`)}
	first.OperationID = issueOperation(t, a, first.Key)
	if _, err := a.Submit(ctx, []lakerecords.Write{first}); err != nil {
		t.Fatal(err)
	}
	staged := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/transactions/commit") {
			select {
			case staged <- struct{}{}:
			case <-ctx.Done():
				return false
			}
			select {
			case <-release:
			case <-ctx.Done():
				return false
			}
		}
		return true
	}, nil)
	oldStore, _ := lakerecords.New(recordOpenerAt(warehouse, endpoint), "lake", "generic")
	old, _ := lakerecords.NewAdmission(db, oldStore, warehouse)
	done := make(chan error, 1)
	go func() { _, err := old.Step(ctx); done <- err }()
	select {
	case <-staged:
	case err := <-done:
		t.Fatalf("old worker failed before staging: %v", err)
	case <-ctx.Done():
		t.Fatal("old worker never staged")
	}
	// Admission must not wait behind the catalog request or a held PG writer lock.
	newer := first
	newer.OperationID = issueOperation(t, a, newer.Key)
	newer.Raw = []byte(`{"version":2}`)
	admitCtx, admitCancel := context.WithTimeout(ctx, time.Second)
	r, err := a.Submit(admitCtx, []lakerecords.Write{newer})
	admitCancel()
	if err != nil || r[0].Revision != 2 {
		t.Fatalf("admission blocked behind lake I/O: %v %v", r, err)
	}
	fresh, _ := lakerecords.NewAdmission(db, s, warehouse)
	startQueueWorker(t, fresh)
	waitReceipt(t, fresh, newer, 2)
	unblock()
	select {
	case err = <-done:
		if !errors.Is(err, lakerecords.ErrUnknown) || !strings.Contains(err.Error(), "Conflict_409") {
			t.Fatalf("late worker not rejected by catalog CAS: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("late worker did not finish")
	}
	got, err := s.Get(ctx, newer.Key)
	if err != nil || got.Revision != 2 || !bytes.Equal(got.Raw, newer.Raw) {
		t.Fatalf("late worker overwrote successor: %+v %v", got, err)
	}
	var pending int
	if err = db.QueryRow(`SELECT sum(pending) FROM lake_admission.collections WHERE namespace=$1`, warehouse).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("late completion corrupted counters: %d %v", pending, err)
	}
	t.Log("replacement worker recovered immutable batch and published successor; late prior commit rejected; admission continued during stalled lake I/O")
}

func TestLakeAdmissionByteCapacity(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, _, a, c := queueFixture(t)
	payload := []byte(`"` + strings.Repeat("x", (1<<20)-2) + `"`)
	makeWrites := func(start, n int) []lakerecords.Write {
		out := make([]lakerecords.Write, n)
		for i := range out {
			out[i] = lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprint(start + i)}, OperationID: "bytes", Raw: payload}
			out[i].OperationID = issueOperation(t, a, out[i].Key)
		}
		return out
	}
	for _, start := range []int{0, 7} {
		if _, err := a.Submit(ctx, makeWrites(start, 7)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Submit(ctx, makeWrites(14, 3)); !errors.Is(err, lakerecords.ErrBackpressure) {
		t.Fatalf("byte limit: %v", err)
	}
	var count int
	var size int64
	if err := db.QueryRow(`SELECT pending,pending_bytes FROM lake_admission.collections WHERE namespace=$1`, warehouse).Scan(&count, &size); err != nil || count != 14 || size > lakerecords.MaxPendingBytes {
		t.Fatalf("byte accounting: %d %d %v", count, size, err)
	}
	t.Logf("pending payload budget rejects an entire over-budget batch; retained synthetic pending raw=%d bytes", 14*len(payload))
}

func TestLakeAdmissionConcurrent(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	warehouse, db, s, a, c := queueFixture(t)
	write := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "same-id"}, OperationID: "same-operation", Raw: []byte(`{"value":0}`)}
	write.OperationID = issueOperation(t, a, write.Key)
	type outcome struct {
		receipts []lakerecords.Receipt
		err      error
		write    lakerecords.Write
	}
	start := make(chan struct{})
	out := make(chan outcome, 16)
	for i := 0; i < 16; i++ {
		go func() { <-start; r, e := a.Submit(ctx, []lakerecords.Write{write}); out <- outcome{r, e, write} }()
	}
	close(start)
	for i := 0; i < 16; i++ {
		got := <-out
		if got.err != nil || len(got.receipts) != 1 || got.receipts[0].Revision != 1 {
			t.Fatalf("concurrent replay: %+v", got)
		}
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&count); err != nil || count != 1 {
		t.Fatalf("concurrent duplicate receipts: %d %v", count, err)
	}
	for i := 0; i < 8; i++ {
		w := write
		w.OperationID = issueOperation(t, a, w.Key)
		w.Raw = []byte(fmt.Sprintf(`{"update":%d}`, i))
		go func(w lakerecords.Write) { r, e := a.Submit(ctx, []lakerecords.Write{w}); out <- outcome{r, e, w} }(w)
	}
	seen := map[int64]bool{}
	var final lakerecords.Write
	for i := 0; i < 8; i++ {
		got := <-out
		if got.err != nil || len(got.receipts) != 1 {
			t.Fatalf("concurrent admission: %+v", got)
		}
		revision := got.receipts[0].Revision
		if seen[revision] || revision < 2 || revision > 9 {
			t.Fatalf("lost/duplicate revision: %d", revision)
		}
		seen[revision] = true
		if revision == 9 {
			final = got.write
		}
	}
	startQueueWorker(t, a)
	waitReceipt(t, a, final, 9)
	got, err := s.Get(ctx, write.Key)
	if err != nil || got.Revision != 9 || !bytes.Equal(got.Raw, final.Raw) {
		t.Fatalf("concurrent order changed: %+v %v", got, err)
	}
	t.Log("16 concurrent identical admissions share one receipt; 8 concurrent successors get unique ordered revisions and exact final bytes")
}

// Run after restarting only this fixture's PostgreSQL/catalog, using the retained
// namespace logged by TestLakeAdmissionByteCapacity. It intentionally starts with
// durable pending payloads and no in-memory worker state.
func TestLakeAdmissionReadRetained(t *testing.T) {
	warehouse := os.Getenv("LAKE_ADMISSION_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained queue namespace only")
	}
	db := queueControl(t)
	s, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	c := jsonprofile.Collection{TenantID: "queue-tenant", CollectionID: "queue-records"}
	startQueueWorker(t, a)
	want := map[string]lakerecords.Mutation{}
	for i := 0; i < 14; i++ {
		w := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: fmt.Sprint(i)}, OperationID: "bytes", Raw: []byte(`"` + strings.Repeat("x", (1<<20)-2) + `"`)}
		if err = db.QueryRow(`SELECT r.operation_id FROM lake_admission.receipts r JOIN lake_admission.heads h USING(namespace,scope,record_hash) WHERE r.namespace=$1 AND h.record_id=$2 AND r.revision=1`, warehouse, w.Key.RecordID).Scan(&w.OperationID); err != nil {
			t.Fatal(err)
		}
		waitReceipt(t, a, w, 1)
		want[w.Key.RecordID] = lakerecords.Mutation{Key: w.Key, OperationID: w.OperationID, Raw: w.Raw}
	}
	assertBatchRows(t, warehouse, batchState(t, warehouse), want)
	var rawRows int
	if err = db.QueryRow(`SELECT count(*) FROM lake_admission.receipts WHERE namespace=$1 AND raw IS NOT NULL`, warehouse).Scan(&rawRows); err != nil || rawRows != 0 {
		t.Fatalf("retained pending payloads not released: %d %v", rawRows, err)
	}
	t.Log("fresh process after control/catalog restart automatically publishes 14 retained 1-MiB records and releases pending payloads")
}

func TestLakeAdmissionIsolation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	ctx := context.Background()
	warehouse, db, s, a, c := queueFixture(t)
	bad := lakerecords.Write{Key: jsonprofile.RecordKey{Collection: c, RecordID: "bad"}, OperationID: "first", Raw: []byte(`{}`)}
	bad.OperationID = issueOperation(t, a, bad.Key)
	if _, err := a.Submit(ctx, []lakerecords.Write{bad}); err != nil {
		t.Fatal(err)
	}
	// Deliberate corruption in this synthetic fixture only. The worker must
	// refuse it, back off, and continue processing an independent collection.
	if _, err := db.Exec(`UPDATE lake_admission.receipts SET digest='corrupt' WHERE namespace=$1`, warehouse); err != nil {
		t.Fatal(err)
	}
	good := bad
	good.Key.CollectionID = "healthy-collection"
	good.OperationID = issueOperation(t, a, good.Key)
	if err := s.EnsureCollection(ctx, good.Key.Collection); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Submit(ctx, []lakerecords.Write{good}); err != nil {
		t.Fatal(err)
	}
	startQueueWorker(t, a)
	waitReceipt(t, a, good, 1)
	r, err := a.Receipt(ctx, bad.Key, bad.OperationID)
	if err != nil || r.Complete {
		t.Fatalf("corrupt operation acknowledged: %+v %v", r, err)
	}
	if _, err = s.Get(ctx, bad.Key); !errors.Is(err, lakerecords.ErrNotFound) {
		t.Fatalf("corrupt operation reached bucket: %v", err)
	}
	t.Log("corrupt pending evidence fails closed without starving another collection")
}
