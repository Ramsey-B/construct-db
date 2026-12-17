package architecture

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func recoveryFixture(t *testing.T, ctx context.Context) (fixture, *authority.Publisher, *authority.MaintenanceRecovery) {
	t.Helper()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	seedCompaction(t, ctx, f, p, 16)
	if err := authority.InitializeMaintenanceRecovery(ctx, f.s); err != nil {
		t.Fatal(err)
	}
	r, err := authority.OpenMaintenanceRecovery(ctx, f.s)
	if err != nil {
		t.Fatal(err)
	}
	p.Recovery = r
	return f, p, r
}

func TestAuthorityMaintenanceRecoveryCrash(t *testing.T) {
	for _, stage := range []string{"compaction_after_gate", "compaction_before_commit", "compaction_after_commit", "compaction_after_completion"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f, _, r := recoveryFixture(t, ctx)
			signal := filepath.Join(t.TempDir(), "stage")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityCrashProcess$", "-test.v")
			cmd.Env = append(os.Environ(), "AUTHORITY_NS="+f.ns, "AUTHORITY_BINDING="+f.binding, "AUTHORITY_CRASH_STAGE="+stage, "AUTHORITY_STAGE_FILE="+signal, "AUTHORITY_RECOVERY=1")
			output, err := cmd.CombinedOutput()
			var killed *exec.ExitError
			if !errors.As(err, &killed) || killed.ProcessState.ExitCode() != -1 {
				t.Fatalf("not signal-killed: %v\n%s", err, output)
			}
			got, err := os.ReadFile(signal)
			if err != nil || string(got) != stage {
				t.Fatal("wrong stage", err)
			}
			if stage != "compaction_after_completion" {
				for i := 0; i < 2; i++ {
					if recovered, err := r.RecoverCompleted(ctx); recovered || !errors.Is(err, authority.ErrMaintenanceBlocked) {
						t.Fatal("unknown work recovered", recovered, err)
					}
				}
				if _, err = f.s.Claim(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
					t.Fatal(err)
				}
				assertRead(t, ctx, f, "a", "0", rawValue, 1)
				return
			}
			// A reopened supervisor discovers and recovers completed work by itself.
			reopened, err := authority.Open(ctx, postgres(t), f.ns, f.binding, authority.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
			recovery, err := authority.OpenMaintenanceRecovery(ctx, reopened)
			if err != nil {
				t.Fatal(err)
			}
			w, err := authority.NewSupervisor(&authority.Publisher{Store: reopened, Lake: openLake(t, ctx, f.binding, false), Recovery: recovery}, authority.DefaultSupervisorConfig())
			if err != nil {
				t.Fatal(err)
			}
			mustWrite(t, ctx, reopened, "b", []records.Input{put("fresh", `true`)}, false, "after-recovery")
			worker, stop := context.WithCancel(ctx)
			done := startSupervisor(worker, w)
			defer func() {
				stop()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
			if _, err = reopened.WaitPublished(ctx, "b", 1); err != nil {
				t.Fatal(err)
			}
			status, err := recovery.Status(ctx)
			if err != nil || status.Phase != "recovered" || status.Recoveries != 1 || status.CompletedAt == nil || status.RecoveredAt == nil {
				t.Fatal(status, err)
			}
			if recovered, err := recovery.RecoverCompleted(ctx); recovered || err != nil {
				t.Fatal("non-idempotent recovery", recovered, err)
			}
			assertRead(t, ctx, f, "a", "0", rawValue, 1)
			assertRead(t, ctx, f, "b", "fresh", `true`, 1)
			t.Logf("AUTOMATIC_RECOVERY phase=%s recoveries=%d", status.Phase, status.Recoveries)
		})
	}
}

func TestAuthorityMaintenanceRecoveryPausedOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, p, r := recoveryFixture(t, ctx)
	entered, release := make(chan struct{}), make(chan struct{})
	p.Observe = func(stage string) {
		if stage == "compaction_after_completion" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() { _, err := p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("completion not reached", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if recovered, err := r.RecoverCompleted(ctx); !recovered || err != nil {
		t.Fatal(recovered, err)
	}
	next := publisher(t, ctx, f)
	close(release)
	if err := <-done; err == nil {
		t.Fatal("old owner released after recovery")
	}
	if _, err := p.Publish(ctx, "a"); !errors.Is(err, authority.ErrFenced) {
		t.Fatal(err)
	}
	mustWrite(t, ctx, f.s, "a", []records.Input{put("0", `[null,1,1]`)}, false, "new")
	drain(t, ctx, next, "a")
	assertRead(t, ctx, f, "a", "0", `[null,1,1]`, 2)
}

func TestAuthorityCleanupPreview(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, p, _ := recoveryFixture(t, ctx)
	if err := authority.InitializeReaderGuard(ctx, f.s, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); err != nil {
		t.Fatal(err)
	}
	preview, err := f.s.PreviewCleanup(ctx, authority.DefaultCleanupPreviewConfig())
	if err != nil || len(preview.Files) != 0 || preview.DeletionAllowed || preview.ReaderGateClosed {
		t.Fatal(preview, err)
	}
	// Age only this disposable fixture's retirement metadata. No object changes.
	if _, err = postgres(t).ExecContext(ctx, "UPDATE "+f.binding+".ducklake_files_scheduled_for_deletion SET schedule_start=clock_timestamp()-interval '3 days'"); err != nil {
		t.Fatal(err)
	}
	cfg := authority.DefaultCleanupPreviewConfig()
	cfg.MaxFiles = 3
	preview, err = f.s.PreviewCleanup(ctx, cfg)
	if err != nil || len(preview.Files) != 3 || !preview.Truncated || preview.DeletionAllowed {
		t.Fatal(preview, err)
	}
	g, err := authority.OpenReaderGuard(ctx, f.s, authority.DefaultReaderGuardConfig())
	if err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	preview, err = f.s.PreviewCleanup(ctx, cfg)
	if err != nil || !preview.ReaderGateClosed || preview.RegisteredReaders != 0 || preview.DeletionAllowed {
		t.Fatal(preview, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	// An overdue registration still counts; the preview never interprets age as
	// termination or repairs a registration. This synthetic orphan stays retained.
	if _, err = postgres(t).ExecContext(ctx, "INSERT INTO "+f.ns+".reader_registrations VALUES ('preview-orphan','a',clock_timestamp()-interval '1 hour',clock_timestamp()-interval '30 minutes')"); err != nil {
		t.Fatal(err)
	}
	preview, err = f.s.PreviewCleanup(ctx, cfg)
	if err != nil || preview.RegisteredReaders != 1 || preview.DeletionAllowed {
		t.Fatal(preview, err)
	}
	assertRead(t, ctx, f, "a", "0", rawValue, 1)
	t.Logf("CLEANUP_PREVIEW rows=%d truncated=%t deletion_allowed=%t", len(preview.Files), preview.Truncated, preview.DeletionAllowed)
}

func TestAuthorityMaintenanceRecoveryReleaseFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, p, r := recoveryFixture(t, ctx)
	db := postgres(t)
	_, err := db.ExecContext(ctx, `CREATE FUNCTION `+f.ns+`.fail_release() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
IF OLD.maintenance_token<>'' AND NEW.maintenance_token='' THEN RAISE EXCEPTION 'synthetic release failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER fail_release BEFORE UPDATE ON `+f.ns+`.control FOR EACH ROW EXECUTE FUNCTION `+f.ns+`.fail_release()`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); err == nil {
		t.Fatal("release failure hidden")
	}
	status, err := r.Status(ctx)
	if err != nil || status.Phase != "completed" || status.CompletedAt == nil {
		t.Fatal("completion proof lost", status, err)
	}
	if recovered, err := r.RecoverCompleted(ctx); recovered || err == nil {
		t.Fatal("failed recovery claimed success", recovered, err)
	}
	status, err = r.Status(ctx)
	if err != nil || status.Phase != "completed" || status.Recoveries != 0 {
		t.Fatal("partial recovery escaped", status, err)
	}
	if _, err = f.s.Claim(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, "DROP TRIGGER fail_release ON "+f.ns+".control"); err != nil {
		t.Fatal(err)
	}
	// Two candidates may race; the control-row transaction makes recovery once-only.
	type result struct {
		ok  bool
		err error
	}
	done := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() { ok, err := r.RecoverCompleted(ctx); done <- result{ok, err} }()
	}
	count := 0
	for i := 0; i < 2; i++ {
		got := <-done
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.ok {
			count++
		}
	}
	if count != 1 {
		t.Fatal("duplicate recovery", count)
	}
	status, err = r.Status(ctx)
	if err != nil || status.Recoveries != 1 || status.Phase != "recovered" {
		t.Fatal(status, err)
	}
	// A new maintenance cycle can reuse the bounded journal without losing its
	// aggregate recovery count; no append-only audit table grows per merge.
	next := publisher(t, ctx, f)
	next.Recovery = r
	if _, err = next.Compact(ctx, "current_records", authority.DefaultCompactionConfig()); err != nil {
		t.Fatal(err)
	}
	status, err = r.Status(ctx)
	if err != nil || status.Recoveries != 1 || status.Phase != "released" {
		t.Fatal(status, err)
	}
	assertRead(t, ctx, f, "a", "0", rawValue, 1)
}

func TestAuthorityMaintenanceRecoveryRejectsMismatchedProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f, p, r := recoveryFixture(t, ctx)
	entered, release := make(chan struct{}), make(chan struct{})
	p.Observe = func(stage string) {
		if stage == "compaction_after_completion" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() { _, err := p.Compact(ctx, "applied_batches", authority.DefaultCompactionConfig()); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Corrupt only the new fixture's journal epoch. A timestamp alone is not proof.
	_, err := postgres(t).ExecContext(ctx, "UPDATE "+f.ns+".maintenance_completion SET epoch=epoch+1")
	if err != nil {
		t.Fatal(err)
	}
	if recovered, err := r.RecoverCompleted(ctx); recovered || !errors.Is(err, authority.ErrInvariant) {
		t.Fatal("mismatched proof accepted", recovered, err)
	}
	close(release)
	if err = <-done; err == nil {
		t.Fatal("old release ignored mismatched journal")
	}
	if _, err = f.s.Claim(ctx); !errors.Is(err, authority.ErrMaintenanceBlocked) {
		t.Fatal("gate lost", err)
	}
	if err = authority.InitializeMaintenanceRecovery(ctx, f.s); !errors.Is(err, authority.ErrMaintenanceBlocked) {
		t.Fatal("initialization repaired damaged state", err)
	}
}
