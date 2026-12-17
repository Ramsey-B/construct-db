package architecture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func seedCompaction(t *testing.T, ctx context.Context, f fixture, p *authority.Publisher, count int) []int64 {
	t.Helper()
	var snapshots []int64
	for i := 0; i < count; i++ {
		mustWrite(t, ctx, f.s, "a", []records.Input{put(fmt.Sprint(i), rawValue)}, false, fmt.Sprint(i))
		if ok, err := p.Publish(ctx, "a"); err != nil || !ok {
			t.Fatal(ok, err)
		}
		h, err := f.s.Head(ctx, "a", fmt.Sprint(i))
		if err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, h.Snapshot)
	}
	return snapshots
}

func activeCompactionFiles(t *testing.T, ctx context.Context, f fixture, table string) int {
	t.Helper()
	var n int
	if err := postgres(t).QueryRowContext(ctx, "SELECT count(*) FROM "+f.binding+".ducklake_data_file f JOIN "+f.binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.table_name=$1 AND f.end_snapshot IS NULL AND t.end_snapshot IS NULL", table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestAuthorityCompactionHistoryAndBudgets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	snapshots := seedCompaction(t, ctx, f, p, 20)
	reader := openLake(t, ctx, f.binding, false)
	pinned, err := reader.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pinned.Rollback()
	var count int
	if err = pinned.QueryRowContext(ctx, "SELECT count(*) FROM lake.current_records").Scan(&count); err != nil || count != 20 {
		t.Fatal(count, err)
	}
	cfg := authority.DefaultCompactionConfig()
	limited := cfg
	limited.MaxFiles = 16
	r, err := p.Compact(ctx, "current_records", limited)
	if err != nil || r.Disposition != "budget_exceeded" {
		t.Fatal(r, err)
	}
	limited = cfg
	limited.MaxBytes = 1024
	r, err = p.Compact(ctx, "current_records", limited)
	if err != nil || r.Disposition != "budget_exceeded" {
		t.Fatal(r, err)
	}
	for _, table := range []string{"current_records", "applied_batches"} {
		before := activeCompactionFiles(t, ctx, f, table)
		r, err = p.Compact(ctx, table, cfg)
		after := activeCompactionFiles(t, ctx, f, table)
		if err != nil || r.Disposition != "merged" || r.FilesProcessed != 20 || r.FilesCreated != 1 || after >= before {
			t.Fatal(table, r, before, after, err)
		}
		t.Logf("COMPACTION_FILES table=%s before=%d after=%d result=%+v", table, before, after, r)
	}
	// A live transaction and every acknowledged historical snapshot retain exact
	// rows and canonical JSON after physical layout changes.
	if err = pinned.QueryRowContext(ctx, "SELECT count(*) FROM lake.current_records").Scan(&count); err != nil || count != 20 {
		t.Fatal("pinned reader", count, err)
	}
	canonical, _ := records.CanonicalJSON([]byte(rawValue))
	for i, snapshot := range snapshots {
		var total, exact, markers int
		query := fmt.Sprintf("SELECT count(*),count(*) FILTER(WHERE data=?) FROM lake.current_records AT (VERSION => %d)", snapshot)
		if err = f.lake.QueryRowContext(ctx, query, string(canonical)).Scan(&total, &exact); err != nil || total != i+1 || exact != total {
			t.Fatal("history changed", snapshot, total, exact, err)
		}
		if err = f.lake.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM lake.applied_batches AT (VERSION => %d)", snapshot)).Scan(&markers); err != nil || markers != i+1 {
			t.Fatal("marker history changed", markers, err)
		}
	}
	mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "0"}}, true, "delete")
	drain(t, ctx, p, "a")
	mustWrite(t, ctx, f.s, "a", []records.Input{put("0", `[null,1,1]`)}, false, "recreate")
	drain(t, ctx, p, "a")
	assertRead(t, ctx, f, "a", "0", `[null,1,1]`, 3)
	assertRead(t, ctx, f, "a", "1", rawValue, 1)
	// Markers from the merge remain usable for normal publication; no loss of
	// heads, receipts or source ordinals is needed to reduce file fan-out.
	if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&count); err != nil || count != 22 {
		t.Fatal(count, err)
	}
}

func TestAuthorityCompactionFencing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	old := publisher(t, ctx, f)
	seedCompaction(t, ctx, f, old, 16)
	entered, release := make(chan struct{}), make(chan struct{})
	old.Observe = func(stage string) {
		if stage == "compaction_before_commit" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := old.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig())
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("compaction never reached commit", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	current := &authority.Publisher{Store: f.s, Lake: openLake(t, ctx, f.binding, false)}
	if err := current.Acquire(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
		t.Fatal("in-flight compaction did not block takeover", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal("protected compaction failed", err)
	}
	if err := current.Acquire(ctx); err != nil {
		t.Fatal("confirmed maintenance did not reopen takeover", err)
	}
	old.Observe = nil
	if _, err := old.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); !errors.Is(err, authority.ErrFenced) {
		t.Fatal(err)
	}
	if r, err := current.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); err != nil || r.Disposition != "insufficient_candidates" {
		t.Fatal(r, err)
	}
	assertRead(t, ctx, f, "a", "0", rawValue, 1)
}

func TestAuthorityCompactionAutomatic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	seedCompaction(t, ctx, f, p, 16)
	cfg := authority.DefaultSupervisorConfig()
	compact := authority.DefaultCompactionConfig()
	compact.Interval = time.Second
	cfg.Compaction = &compact
	w, err := authority.NewSupervisor(p, cfg)
	if err != nil {
		t.Fatal(err)
	}
	worker, stop := context.WithCancel(ctx)
	done := startSupervisor(worker, w)
	defer func() {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	for w.Status().Compactions < 2 {
		if w.Status().State == "failed" {
			t.Fatal(w.Status())
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	mustWrite(t, ctx, f.s, "b", []records.Input{put("0", `"other tenant"`)}, false, "other")
	if _, err = f.s.WaitPublished(ctx, "b", 1); err != nil {
		t.Fatal(err)
	}
	assertRead(t, ctx, f, "b", "0", `"other tenant"`, 1)
	assertRead(t, ctx, f, "a", "0", rawValue, 1)
	t.Logf("AUTOMATIC_COMPACTION %+v", w.Status())
}

func TestAuthorityCompactionCrashGate(t *testing.T) {
	for _, stage := range []string{"compaction_after_gate", "compaction_before_commit", "compaction_after_commit"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f := authorityFixture(t, ctx, authority.DefaultLimits())
			p := publisher(t, ctx, f)
			seedCompaction(t, ctx, f, p, 16)
			signal := filepath.Join(t.TempDir(), "stage")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityCrashProcess$", "-test.v")
			cmd.Env = append(os.Environ(), "AUTHORITY_NS="+f.ns, "AUTHORITY_BINDING="+f.binding, "AUTHORITY_CRASH_STAGE="+stage, "AUTHORITY_STAGE_FILE="+signal)
			output, err := cmd.CombinedOutput()
			var killed *exec.ExitError
			if !errors.As(err, &killed) || killed.ProcessState.ExitCode() != -1 {
				t.Fatalf("not signal-killed: %v\n%s", err, output)
			}
			got, err := os.ReadFile(signal)
			if err != nil || string(got) != stage {
				t.Fatal("wrong crash boundary", err)
			}
			reopened, err := authority.Open(ctx, postgres(t), f.ns, f.binding, authority.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				if _, err = reopened.Claim(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
					t.Fatal("crashed maintenance gate was stolen", err)
				}
			}
			wantFiles := 16
			if stage == "compaction_after_commit" {
				wantFiles = 1
			}
			if got := activeCompactionFiles(t, ctx, f, "applied_batches"); got != wantFiles {
				t.Fatal("partial compaction", got, wantFiles)
			}
			assertRead(t, ctx, f, "a", "0", rawValue, 1)
			mustWrite(t, ctx, reopened, "a", []records.Input{put("later", `true`)}, false, "pending")
			status, err := reopened.Status(ctx, "a")
			if err != nil || status.Published != 16 || status.PendingBatches != 1 {
				t.Fatal(status, err)
			}
			t.Log("CRASH_GATE preserved; confirmed-dead child is not itself an authorized recovery operation")
		})
	}
}

func TestAuthorityCompactionReleaseFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	seedCompaction(t, ctx, f, p, 16)
	_, err := postgres(t).ExecContext(ctx, `CREATE FUNCTION `+f.ns+`.fail_maintenance_release() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
IF OLD.maintenance_token<>'' AND NEW.maintenance_token='' THEN RAISE EXCEPTION 'synthetic release failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER fail_maintenance_release BEFORE UPDATE ON `+f.ns+`.control FOR EACH ROW EXECUTE FUNCTION `+f.ns+`.fail_maintenance_release()`)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); err == nil || r.Disposition == "merged" {
		t.Fatal("release failure hidden", r, err)
	}
	if _, err = f.s.Claim(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
		t.Fatal(err)
	}
	if _, err = p.Publish(ctx, "a"); !errors.Is(err, authority.ErrFenced) {
		t.Fatal("failed owner continued", err)
	}
	if got := activeCompactionFiles(t, ctx, f, "applied_batches"); got != 1 {
		t.Fatal("native commit was not exercised", got)
	}
	assertRead(t, ctx, f, "a", "0", rawValue, 1)
}
