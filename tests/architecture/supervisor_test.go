package architecture

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func supervisor(t *testing.T, ctx context.Context, f fixture) *authority.Supervisor {
	t.Helper()
	cfg := authority.DefaultSupervisorConfig()
	cfg.PageSize = 1
	cfg.PollInterval = 5 * time.Millisecond
	cfg.RetryMin = time.Second
	cfg.RetryMax = time.Second
	w, err := authority.NewSupervisor(&authority.Publisher{Store: f.s, Lake: openLake(t, ctx, f.binding, false)}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return w
}
func awaitSupervisor(t *testing.T, ctx context.Context, w *authority.Supervisor, state string) authority.SupervisorStatus {
	t.Helper()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		v := w.Status()
		if v.State == state {
			return v
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %+v", state, v)
		case <-tick.C:
		}
	}
}
func startSupervisor(ctx context.Context, w *authority.Supervisor) <-chan error {
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	return done
}

func TestAuthoritySupervisorFairDiscovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	for i := 0; i < 20; i++ {
		mustWrite(t, ctx, f.s, "hot", []records.Input{put("r", fmt.Sprint(i))}, false, fmt.Sprint(i))
	}
	mustWrite(t, ctx, f.s, "cold", []records.Input{put("r", `true`)}, false, "cold")
	observed := make(chan int64, 8)
	f.s.Observe = func(stage string) {
		if stage == "after_ack_commit" {
			cold, e1 := f.s.Status(ctx, "cold")
			hot, e2 := f.s.Status(ctx, "hot")
			if e1 == nil && e2 == nil && cold.Published == 1 {
				select {
				case observed <- hot.Published:
				default:
				}
			}
		}
	}
	w := supervisor(t, ctx, f)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	select {
	case hot := <-observed:
		if hot != authority.PublicationWindowBatches {
			t.Fatalf("hot tenant monopolized dispatch: %d batches", hot)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	late := mustWrite(t, ctx, f.s, "late", []records.Input{put("r", rawValue)}, false, "late")
	if _, err := f.s.WaitPublished(ctx, "late", late.Token); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.WaitPublished(ctx, "hot", 20); err != nil {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "late", "r", rawValue, 1)
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var count int
	if err := postgres(t).QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".publication_queue").Scan(&count); err != nil || count != 0 {
		t.Fatalf("completed tasks leaked: %d %v", count, err)
	}
}

func TestAuthoritySupervisorDurableBackoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	db := postgres(t)
	_, err := db.ExecContext(ctx, `CREATE FUNCTION `+f.ns+`.fail_bad_ack() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.tenant='bad' AND NEW.published>OLD.published THEN RAISE EXCEPTION 'synthetic acknowledgment failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER fail_bad_ack BEFORE UPDATE ON `+f.ns+`.tenants FOR EACH ROW EXECUTE FUNCTION `+f.ns+`.fail_bad_ack();`)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, ctx, f.s, "bad", []records.Input{put("r", `1`)}, false, "bad1")
	mustWrite(t, ctx, f.s, "good", []records.Input{put("r", `2`)}, false, "good")
	w := supervisor(t, ctx, f)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	if _, err = f.s.WaitPublished(ctx, "good", 1); err != nil {
		t.Fatal(err)
	}
	stop()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var due time.Time
	var failures int
	var code string
	if err = db.QueryRowContext(ctx, "SELECT due_at,failures,last_error FROM "+f.ns+".publication_queue WHERE tenant='bad'").Scan(&due, &failures, &code); err != nil || failures < 1 || code != "publication_retry" {
		t.Fatal(due, failures, code, err)
	}
	// Additional ingestion cannot erase a failed prefix's retry deadline.
	mustWrite(t, ctx, f.s, "bad", []records.Input{put("r", `3`)}, false, "bad2")
	var after time.Time
	if err = db.QueryRowContext(ctx, "SELECT due_at FROM "+f.ns+".publication_queue WHERE tenant='bad'").Scan(&after); err != nil || !after.Equal(due) {
		t.Fatal("retry deadline changed", err)
	}
	f.s, err = authority.Open(ctx, db, f.ns, f.binding, authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "DROP TRIGGER fail_bad_ack ON "+f.ns+".tenants"); err != nil {
		t.Fatal(err)
	}
	next := supervisor(t, ctx, f)
	worker2, stop2 := context.WithCancel(ctx)
	defer stop2()
	done2 := startSupervisor(worker2, next)
	// No manual publication call or deadline reset: repaired work resumes itself.
	if _, err = f.s.WaitPublished(ctx, "bad", 2); err != nil {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "bad", "r", `3`, 2)
	stop2()
	if err = <-done2; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var markers int
	if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches WHERE tenant='bad'").Scan(&markers); err != nil || markers != 2 {
		t.Fatal(markers, err)
	}
}

func TestAuthoritySupervisorStandbyAndLeaseLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	first := supervisor(t, ctx, f)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, first)
	active := awaitSupervisor(t, ctx, first, "idle")
	second := supervisor(t, ctx, f)
	worker2, stop2 := context.WithCancel(ctx)
	defer stop2()
	done2 := startSupervisor(worker2, second)
	awaitSupervisor(t, ctx, second, "standby")
	var epoch int64
	db := postgres(t)
	if err := db.QueryRowContext(ctx, "SELECT epoch FROM "+f.ns+".control WHERE id=1").Scan(&epoch); err != nil || epoch != 1 {
		t.Fatal("standby churned epoch", epoch, err)
	}
	// Terminate only the exact dedicated connection reported by THIS fixture's
	// owner. The independent write pool and PostgreSQL server stay alive.
	var killed bool
	if err := db.QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", active.LeadershipPID).Scan(&killed); err != nil || !killed {
		t.Fatal(killed, err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("lost lease did not stop owner")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	awaitSupervisor(t, ctx, second, "idle")
	v := mustWrite(t, ctx, f.s, "new", []records.Input{put("r", rawValue)}, false, "new")
	if _, err := f.s.WaitPublished(ctx, "new", v.Token); err != nil {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "new", "r", rawValue, 1)
	stop2()
	if err := <-done2; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, "SELECT epoch FROM "+f.ns+".control WHERE id=1").Scan(&epoch); err != nil || epoch != 2 {
		t.Fatal(epoch, err)
	}
}

func TestAuthoritySupervisorMigration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	db := postgres(t)
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "old")
	// Recreate only the v1 layout in this private fixture; old services are absent.
	if _, err := db.ExecContext(ctx, "DROP TABLE "+f.ns+".publication_queue; ALTER TABLE "+f.ns+".control DROP COLUMN maintenance_token; UPDATE "+f.ns+".control SET version=1 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := authority.Open(ctx, db, f.ns, f.binding, authority.DefaultLimits()); !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("old schema opened without migration", err)
	}
	for i := 0; i < 2; i++ {
		if err := authority.MigrateSupervision(ctx, db, f.ns, f.binding); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	for i := 0; i < 2; i++ {
		if err = authority.MigrateCompactionGate(ctx, db, f.ns, f.binding); err != nil {
			t.Fatal(err)
		}
	}
	f.s, err = authority.Open(ctx, db, f.ns, f.binding, authority.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	tasks, err := f.s.ReadyTenants(ctx, 1)
	if err != nil || len(tasks) != 1 || tasks[0].Sequence != 1 {
		t.Fatal(tasks, err)
	}
	w := supervisor(t, ctx, f)
	worker, stop := context.WithCancel(ctx)
	defer stop()
	done := startSupervisor(worker, w)
	if _, err = f.s.WaitPublished(ctx, "a", 1); err != nil {
		t.Fatal(err)
	}
	stop()
	if err = <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 1)
}

func TestAuthoritySupervisorFailsClosed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "first")
	if _, err := postgres(t).ExecContext(ctx, "UPDATE "+f.ns+".outbox SET hash='damaged' WHERE tenant='a' AND sequence=1"); err != nil {
		t.Fatal(err)
	}
	w := supervisor(t, ctx, f)
	if err := w.Run(ctx); !errors.Is(err, authority.ErrInvariant) {
		t.Fatalf("corrupt outbox did not stop supervision: %v", err)
	}
	status := w.Status()
	if status.State != "failed" || status.LastErrorCode != "publication_terminal" || status.RetryAttempts != 0 || status.LeadershipPID != 0 {
		t.Fatalf("unexpected terminal status: %+v", status)
	}
	st, err := f.s.Status(ctx, "a")
	if err != nil || st.Published != 0 || st.PendingBatches != 1 {
		t.Fatalf("unverified data acknowledged: %+v %v", st, err)
	}
	// Terminal exit must release the session lock as well as report failure.
	next := supervisor(t, ctx, f)
	if err = next.Run(ctx); !errors.Is(err, authority.ErrInvariant) {
		t.Fatalf("successor blocked by leaked ownership: %v", err)
	}
}
