package architecture

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func postgres(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", os.Getenv("PROBE_PG_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(16)
	t.Cleanup(func() { db.Close() })
	return db
}

type fixture struct {
	s           *authority.Store
	lake        *sql.DB
	ns, binding string
}

func authorityFixture(t *testing.T, ctx context.Context, limits authority.Limits) fixture {
	t.Helper()
	if os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("isolated architecture Compose only")
	}
	id := fmt.Sprint(time.Now().UnixNano())
	ns, binding := "authority_"+id, "slice_"+id
	lake := openLake(t, ctx, binding, true)
	s, err := authority.Create(ctx, postgres(t), ns, binding, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.InitializeLake(ctx, lake, binding); err != nil {
		t.Fatal(err)
	}
	return fixture{s, lake, ns, binding}
}
func put(id, raw string) records.Input {
	return records.Input{RecordID: id, Data: json.RawMessage(raw)}
}
func mustWrite(t *testing.T, ctx context.Context, s *authority.Store, tenant string, in []records.Input, deleting bool, key string) authority.Receipt {
	t.Helper()
	v, err := s.Write(ctx, tenant, in, deleting, key)
	if err != nil {
		t.Fatal(err)
	}
	return v
}
func publisher(t *testing.T, ctx context.Context, f fixture) *authority.Publisher {
	t.Helper()
	p := &authority.Publisher{Store: f.s, Lake: openLake(t, ctx, f.binding, false)}
	if err := p.Acquire(ctx); err != nil {
		t.Fatal(err)
	}
	return p
}
func drain(t *testing.T, ctx context.Context, p *authority.Publisher, tenant string) {
	t.Helper()
	for i := 0; i < 100; i++ {
		ok, err := p.Publish(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return
		}
	}
	t.Fatal("unbounded drain")
}
func assertRead(t *testing.T, ctx context.Context, f fixture, tenant, id, raw string, revision int64) {
	t.Helper()
	h, err := authority.ReadReference(ctx, f.s, f.lake, tenant, id)
	if err != nil {
		t.Fatal(err)
	}
	want, err := records.CanonicalJSON([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	if h.Data != string(want) || h.Revision != revision {
		t.Fatalf("unexpected head: %+v want=%s revision=%d", h, want, revision)
	}
}

func TestAuthorityLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	in := []records.Input{put("r", rawValue), put("victim", `[null,1,1]`)}
	first := mustWrite(t, ctx, f.s, "a", in, false, "initial")
	if first.Token != 1 || len(first.Results) != 2 {
		t.Fatal(first)
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
	short, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	if _, err := f.s.WaitPublished(short, "a", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stale publication accepted: %v", err)
	}
	stop()
	p := publisher(t, ctx, f)
	drain(t, ctx, p, "a")
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
	h, _ := f.s.Head(ctx, "a", "r")
	if h.DataResident || h.Snapshot == 0 {
		t.Fatal("published head was not evicted")
	}
	unchanged := mustWrite(t, ctx, f.s, "a", in, false, "again")
	if unchanged.Token != 1 || unchanged.Results[0].Status != "unchanged" {
		t.Fatal(unchanged)
	}
	zero := int64(0)
	bad := []records.Input{put("r", `{"replace":true}`), {RecordID: "victim", Data: json.RawMessage(`{}`), ExpectedRevision: &zero}}
	if _, err := f.s.Write(ctx, "a", bad, false, "rollback"); !errors.Is(err, authority.ErrRevision) {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
	if st, _ := f.s.Status(ctx, "a"); st.Accepted != 1 || st.PendingBatches != 0 {
		t.Fatal(st)
	}
	replaced := mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `{"replace":true}`)}, false, "replace")
	if replaced.Token != 2 || replaced.Results[0].Revision != 2 {
		t.Fatal(replaced)
	}
	// Newer pending state must survive acknowledgment of earlier publications.
	drain(t, ctx, p, "a")
	assertRead(t, ctx, f, "a", "r", `{"replace":true}`, 2)
	if replay := mustWrite(t, ctx, f.s, "a", in, false, "initial"); !reflect.DeepEqual(replay, first) {
		t.Fatal("retry changed original receipt")
	}
	if _, err := f.s.Write(ctx, "a", []records.Input{put("r", `{}`)}, false, "initial"); !errors.Is(err, authority.ErrRetry) {
		t.Fatal(err)
	}
	deleted := mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "r"}, {RecordID: "missing"}}, true, "delete")
	if deleted.Results[0].Revision != 3 || deleted.Results[1].Revision != 1 {
		t.Fatal(deleted)
	}
	mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "r"}}, true, "")
	if _, err := f.s.Head(ctx, "a", "r"); !errors.Is(err, authority.ErrNotFound) {
		t.Fatal(err)
	}
	drain(t, ctx, p, "a")
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `null`)}, false, "resurrect")
	mustWrite(t, ctx, f.s, "b", []records.Input{put("r", `{"other":true}`)}, false, "initial")
	drain(t, ctx, p, "a")
	drain(t, ctx, p, "b")
	assertRead(t, ctx, f, "a", "r", `null`, 4)
	assertRead(t, ctx, f, "b", "r", `{"other":true}`, 1)
	st, err := f.s.WaitPublished(ctx, "a", 4)
	if err != nil || st.PendingBytes != 0 || st.PendingBatches != 0 {
		t.Fatalf("%+v %v", st, err)
	}
	var count int
	if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches WHERE tenant='a'").Scan(&count); err != nil || count != 4 {
		t.Fatalf("markers=%d err=%v", count, err)
	}
}

func TestAuthorityCapacityAndConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.Limits{PendingBytes: 1 << 20, PendingBatches: 1})
	in := []records.Input{put("r", rawValue)}
	var wg sync.WaitGroup
	results := make(chan authority.Receipt, 16)
	errs := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); v, err := f.s.Write(ctx, "a", in, false, "same"); results <- v; errs <- err }()
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for v := range results {
		if v.Token != 1 || v.Results[0].Revision != 1 {
			t.Fatal(v)
		}
	}
	if _, err := f.s.Write(ctx, "a", []records.Input{put("r", `2`), put("new", `3`)}, false, "blocked"); !errors.Is(err, authority.ErrCapacity) {
		t.Fatal(err)
	}
	if _, err := f.s.Head(ctx, "a", "new"); !errors.Is(err, authority.ErrNotFound) {
		t.Fatal("partial batch escaped")
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
	mustWrite(t, ctx, f.s, "a", in, false, "unchanged-at-capacity")
	// Another tenant has its own admission/commit row.
	mustWrite(t, ctx, f.s, "b", in, false, "same")
	p := publisher(t, ctx, f)
	drain(t, ctx, p, "a")
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `2`), put("new", `3`)}, false, "blocked")
	drain(t, ctx, p, "a")
	assertRead(t, ctx, f, "a", "r", `2`, 2)
	// A byte rejection also rolls back tenant/head/outbox/retry state.
	tiny, err := authority.Open(ctx, postgres(t), f.ns, f.binding, authority.Limits{PendingBytes: 1, PendingBatches: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tiny.Write(ctx, "too-large", in, false, "k"); !errors.Is(err, authority.ErrCapacity) {
		t.Fatal(err)
	}
}

func TestAuthorityFenceAndIndependentIngest(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `1`)}, false, "first")
	old := publisher(t, ctx, f)
	reached, release := make(chan struct{}), make(chan struct{})
	old.Observe = func(stage string) {
		if stage == "after_lake_fence" {
			close(reached)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() { _, err := old.Publish(ctx, "a"); done <- err }()
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// This succeeds while the old publisher holds an uncommitted lake transaction.
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `2`)}, false, "second")
	assertRead(t, ctx, f, "a", "r", `2`, 2)
	newOwner := publisher(t, ctx, f)
	close(release)
	if err := <-done; err == nil {
		t.Fatal("stale in-flight transaction committed after takeover")
	}
	if _, err := old.Publish(ctx, "a"); !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("stale future transaction accepted: %v", err)
	}
	// Publishing revision 1 must not evict a still-pending revision 2 head.
	if ok, err := newOwner.Publish(ctx, "a"); err != nil || !ok {
		t.Fatal(ok, err)
	}
	h, err := f.s.Head(ctx, "a", "r")
	if err != nil || !h.DataResident || h.Revision != 2 {
		t.Fatalf("new head lost: %+v %v", h, err)
	}
	drain(t, ctx, newOwner, "a")
	assertRead(t, ctx, f, "a", "r", `2`, 2)
	var count int
	if err := f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&count); err != nil || count != 2 {
		t.Fatalf("publication count=%d err=%v", count, err)
	}
}

func TestAuthorityTakeoverAfterCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `1`)}, false, "first")
	old := publisher(t, ctx, f)
	reached, release := make(chan struct{}), make(chan struct{})
	old.Observe = func(stage string) {
		if stage == "after_lake_commit" {
			close(reached)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() { _, err := old.Publish(ctx, "a"); done <- err }()
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// The successor replays the committed marker, acknowledges it, then replaces
	// that record again before the old owner chooses its acknowledgment snapshot.
	next := publisher(t, ctx, f)
	drain(t, ctx, next, "a")
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `2`)}, false, "second")
	drain(t, ctx, next, "a")
	close(release)
	if err := <-done; !errors.Is(err, authority.ErrFenced) {
		t.Fatalf("stale acknowledgment: %v", err)
	}
	assertRead(t, ctx, f, "a", "r", `2`, 2)
	st, err := f.s.Status(ctx, "a")
	if err != nil || st.Published != 2 || st.PendingBytes != 0 {
		t.Fatalf("%+v %v", st, err)
	}
}

func TestAuthorityRejectsDamagedEvidence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	if _, err := authority.Open(ctx, postgres(t), f.ns, "wrong-binding", authority.DefaultLimits()); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal(err)
	}
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `1`)}, false, "first")
	p := publisher(t, ctx, f)
	// Simulate loss of the response AFTER lake commit without releasing the
	// pending payload. Deliberately damage that exact committed marker afterward.
	p.Observe = func(stage string) {
		if stage == "after_lake_commit" {
			cancel()
		}
	}
	if _, err := p.Publish(ctx, "a"); err == nil {
		t.Fatal("canceled acknowledgment unexpectedly succeeded")
	}
	recovery, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	runSQL(t, recovery, f.lake, "UPDATE lake.applied_batches SET hash='damaged' WHERE tenant='a' AND sequence=1")
	next := publisher(t, recovery, f)
	if _, err := next.Publish(recovery, "a"); !errors.Is(err, authority.ErrInvariant) {
		t.Fatalf("damaged evidence accepted: %v", err)
	}
	st, err := f.s.Status(recovery, "a")
	if err != nil || st.Published != 0 || st.PendingBatches != 1 || st.PendingBytes == 0 {
		t.Fatalf("released unverified outbox: %+v %v", st, err)
	}
	h, err := f.s.Head(recovery, "a", "r")
	if err != nil || !h.DataResident {
		t.Fatalf("released unverified head: %+v %v", h, err)
	}
}

func TestAuthorityAutomaticPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- p.Run(worker, "a", 5*time.Millisecond) }()
	v := mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "automatic")
	if _, err := f.s.WaitPublished(ctx, "a", v.Token); err != nil {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAuthorityHeadDoesNotPinOldSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("long-lived", rawValue)}, false, "first")
	drain(t, ctx, p, "a")
	h, err := f.s.Head(ctx, "a", "long-lived")
	if err != nil || h.Snapshot == 0 {
		t.Fatal(h, err)
	}
	mustWrite(t, ctx, f.s, "a", []records.Input{put("other", `2`)}, false, "second")
	drain(t, ctx, p, "a")
	// Expire only an exact, old snapshot in this private fixture, not current
	// data or active readers. This is not a production retention implementation.
	runSQL(t, ctx, f.lake, fmt.Sprintf("CALL ducklake_expire_snapshots('lake', versions => [%d])", h.Snapshot))
	assertRead(t, ctx, f, "a", "long-lived", rawValue, 1)
}

func TestAuthorityCrashProcess(t *testing.T) {
	stage := os.Getenv("AUTHORITY_CRASH_STAGE")
	if os.Getenv("ARCHITECTURE_PROBE") != "1" || stage == "" {
		t.Skip("crash subprocess only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := authority.Open(ctx, postgres(t), os.Getenv("AUTHORITY_NS"), os.Getenv("AUTHORITY_BINDING"), authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	kill := func(at string) {
		if at == stage {
			if err := os.WriteFile(os.Getenv("AUTHORITY_STAGE_FILE"), []byte(at), 0600); err != nil {
				t.Fatal(err)
			}
			process, _ := os.FindProcess(os.Getpid())
			_ = process.Kill()
			os.Exit(99)
		}
	}
	s.Observe = kill
	if strings.Contains(stage, "write_commit") {
		mustWrite(t, ctx, s, "a", []records.Input{put("r", rawValue)}, false, "crash")
	} else {
		p := &authority.Publisher{Store: s, Lake: openLake(t, ctx, os.Getenv("AUTHORITY_BINDING"), false), Observe: kill}
		if os.Getenv("AUTHORITY_RECOVERY") == "1" {
			p.Recovery, err = authority.OpenMaintenanceRecovery(ctx, s)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err = p.Acquire(ctx); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(stage, "compaction_") {
			_, err = p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig())
		} else if os.Getenv("AUTHORITY_CRASH_WINDOW") == "1" {
			_, err = p.PublishWindow(ctx, "a")
		} else {
			_, err = p.Publish(ctx, "a")
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("crash stage not reached")
}

func TestAuthorityCrashBoundaries(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("isolated architecture Compose only")
	}
	for _, stage := range []string{"before_write_commit", "after_write_commit", "after_lake_fence", "before_lake_commit", "after_lake_commit", "before_ack_commit", "after_ack_commit"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			f := authorityFixture(t, ctx, authority.DefaultLimits())
			in := []records.Input{put("r", rawValue)}
			if !strings.Contains(stage, "write_commit") {
				mustWrite(t, ctx, f.s, "a", in, false, "crash")
			}
			signal := filepath.Join(t.TempDir(), "stage")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityCrashProcess$", "-test.v")
			cmd.Env = append(os.Environ(), "AUTHORITY_NS="+f.ns, "AUTHORITY_BINDING="+f.binding, "AUTHORITY_CRASH_STAGE="+stage, "AUTHORITY_STAGE_FILE="+signal)
			output, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatal("child did not die")
			}
			var killed *exec.ExitError
			if !errors.As(err, &killed) || killed.ProcessState.ExitCode() != -1 {
				t.Fatalf("child was not terminated by a signal: %v\n%s", err, output)
			}
			got, readErr := os.ReadFile(signal)
			if readErr != nil || string(got) != stage {
				t.Fatalf("wrong crash boundary: %v\n%s", readErr, output)
			}
			if stage == "before_write_commit" {
				if _, err := f.s.Head(ctx, "a", "r"); !errors.Is(err, authority.ErrNotFound) {
					t.Fatal("uncommitted write escaped")
				}
			}
			// Re-open authority and re-submit identical input as after a lost response.
			f.s, err = authority.Open(ctx, postgres(t), f.ns, f.binding, authority.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			v := mustWrite(t, ctx, f.s, "a", in, false, "crash")
			if v.Token != 1 || v.Results[0].Revision != 1 {
				t.Fatalf("duplicate write: %+v", v)
			}
			var markers int
			if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&markers); err != nil {
				t.Fatal(err)
			}
			committed := stage == "after_lake_commit" || stage == "before_ack_commit" || stage == "after_ack_commit"
			want := 0
			if committed {
				want = 1
			}
			if markers != want {
				t.Fatalf("markers before recovery=%d want=%d", markers, want)
			}
			p := publisher(t, ctx, f)
			drain(t, ctx, p, "a")
			assertRead(t, ctx, f, "a", "r", rawValue, 1)
			st, err := f.s.WaitPublished(ctx, "a", v.Token)
			if err != nil || st.PendingBytes != 0 || st.PendingBatches != 0 {
				t.Fatalf("%+v %v", st, err)
			}
			if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&markers); err != nil || markers != 1 {
				t.Fatalf("duplicate publication: %d %v", markers, err)
			}
		})
	}
}
