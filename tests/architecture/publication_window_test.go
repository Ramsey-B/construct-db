package architecture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func TestAuthorityPublicationWindowBoundsAndHeads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	p := publisher(t, ctx, f)
	for i := 0; i < 10; i++ {
		mustWrite(t, ctx, f.s, "a", []records.Input{loadInput("r", fmt.Sprintf(`{"generation":%d,"n":0.123456789123456781}`, i))}, false, fmt.Sprint(i))
	}
	// A newer head appears after the lake commits but before acknowledgment.
	p.Observe = func(stage string) {
		if stage == "after_lake_commit" {
			mustWrite(t, ctx, f.s, "a", []records.Input{loadInput("r", rawValue)}, false, "racing")
		}
	}
	if n, err := p.PublishWindow(ctx, "a"); err != nil || n != 8 {
		t.Fatal(n, err)
	}
	h, err := f.s.Head(ctx, "a", "r")
	if err != nil || !h.DataResident || h.Revision != 11 {
		t.Fatal("evicted newer pending head", h, err)
	}
	p.Observe = nil
	if n, err := p.PublishWindow(ctx, "a"); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	assertRead(t, ctx, f, "a", "r", rawValue, 11)
	var files int
	if err := postgres(t).QueryRowContext(ctx, "SELECT count(*) FROM "+f.binding+".ducklake_data_file f JOIN "+f.binding+".ducklake_table t ON t.table_id=f.table_id WHERE t.table_name='current_records'").Scan(&files); err != nil || files != 2 {
		t.Fatal("expected one data file per window, not per original batch", files, err)
	}
	// Six approximately 3-MiB batches: the byte cap must stop before the count cap.
	for generation := 0; generation < 6; generation++ {
		var batch []records.Input
		for i := 0; i < 6; i++ {
			batch = append(batch, put(fmt.Sprint(i), fmt.Sprintf(`"%d%s"`, generation, strings.Repeat("x", 512<<10))))
		}
		mustWrite(t, ctx, f.s, "large", batch, false, fmt.Sprint(generation))
	}
	if n, err := p.PublishWindow(ctx, "large"); err != nil || n != 5 {
		t.Fatal("byte cap", n, err)
	}
	if n, err := p.PublishWindow(ctx, "large"); err != nil || n != 1 {
		t.Fatal("remaining whole batch", n, err)
	}
	status, err := f.s.Status(ctx, "large")
	if err != nil || status.Published != 6 || status.PendingBytes != 0 {
		t.Fatal(status, err)
	}
}

func TestAuthorityPublicationWindowFencing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	for i := 0; i < 3; i++ {
		mustWrite(t, ctx, f.s, "a", []records.Input{put("r", fmt.Sprint(i))}, false, fmt.Sprint(i))
	}
	old := publisher(t, ctx, f)
	entered, release := make(chan struct{}), make(chan struct{})
	old.Observe = func(stage string) {
		if stage == "after_lake_fence" {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	done := make(chan error, 1)
	go func() { _, err := old.PublishWindow(ctx, "a"); done <- err }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	mustWrite(t, ctx, f.s, "b", []records.Input{put("r", `true`)}, false, "independent")
	current := publisher(t, ctx, f)
	close(release)
	if err := <-done; err == nil {
		t.Fatal("stale in-flight window committed")
	}
	old.Observe = nil
	if _, err := old.PublishWindow(ctx, "a"); !errors.Is(err, authority.ErrFenced) {
		t.Fatal("stale publisher not fenced", err)
	}
	if n, err := current.PublishWindow(ctx, "a"); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	assertRead(t, ctx, f, "a", "r", `2`, 3)
}

func TestAuthorityPublicationWindowCrashBoundaries(t *testing.T) {
	if os.Getenv("ARCHITECTURE_PROBE") != "1" {
		t.Skip("isolated architecture Compose only")
	}
	for _, stage := range []string{"after_lake_fence", "before_lake_commit", "after_lake_commit", "before_ack_commit", "after_ack_commit"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()
			f := authorityFixture(t, ctx, authority.DefaultLimits())
			mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue), put("victim", `[null,1,1]`)}, false, "one")
			mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "r"}}, true, "two")
			mustWrite(t, ctx, f.s, "a", []records.Input{put("r", `{"recreated":true}`)}, false, "three")
			mustWrite(t, ctx, f.s, "b", []records.Input{put("r", `"other tenant"`)}, false, "other")
			signal := filepath.Join(t.TempDir(), "stage")
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityCrashProcess$", "-test.v")
			cmd.Env = append(os.Environ(), "AUTHORITY_NS="+f.ns, "AUTHORITY_BINDING="+f.binding, "AUTHORITY_CRASH_STAGE="+stage, "AUTHORITY_STAGE_FILE="+signal, "AUTHORITY_CRASH_WINDOW=1")
			output, err := cmd.CombinedOutput()
			var killed *exec.ExitError
			if !errors.As(err, &killed) || killed.ProcessState.ExitCode() != -1 {
				t.Fatalf("not signal-killed: %v\n%s", err, output)
			}
			got, e := os.ReadFile(signal)
			if e != nil || string(got) != stage {
				t.Fatalf("wrong crash boundary: %v\n%s", e, output)
			}
			var markers int
			want := 0
			if stage == "after_lake_commit" || stage == "before_ack_commit" || stage == "after_ack_commit" {
				want = 3
			}
			if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&markers); err != nil || markers != want {
				t.Fatalf("partial window escaped: %d %v", markers, err)
			}
			status, err := f.s.Status(ctx, "a")
			wantPublished := int64(0)
			if stage == "after_ack_commit" {
				wantPublished = 3
			}
			if err != nil || status.Published != wantPublished {
				t.Fatal("partial acknowledgment", status, err)
			}
			// Enlarge the retry window after an ambiguous prior lake commit.
			mustWrite(t, ctx, f.s, "a", []records.Input{put("r", rawValue)}, false, "four")
			last := mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "victim"}}, true, "five")
			p := publisher(t, ctx, f)
			n, err := p.PublishWindow(ctx, "a")
			if err != nil || n != 5-int(wantPublished) {
				t.Fatal("recovery", n, err)
			}
			assertRead(t, ctx, f, "a", "r", rawValue, 4)
			assertRead(t, ctx, f, "b", "r", `"other tenant"`, 1)
			if _, err = authority.ReadReference(ctx, f.s, f.lake, "a", "victim"); !errors.Is(err, authority.ErrNotFound) {
				t.Fatal("deleted head resurrected", err)
			}
			status, err = f.s.Status(ctx, "a")
			if err != nil || status.Published != last.Token || status.PendingBytes != 0 || status.PendingBatches != 0 {
				t.Fatal(status, err)
			}
			if err = f.lake.QueryRowContext(ctx, "SELECT count(*) FROM lake.applied_batches").Scan(&markers); err != nil || markers != 5 {
				t.Fatal("duplicate/lost markers", markers, err)
			}
			if n, err = p.PublishWindow(ctx, "a"); err != nil || n != 0 {
				t.Fatal("nonempty drained window", n, err)
			}
		})
	}
}

func TestAuthorityPublicationWindowEvidence(t *testing.T) {
	for _, kind := range []string{"gap", "body", "marker"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f := authorityFixture(t, ctx, authority.DefaultLimits())
			for i := 0; i < 3; i++ {
				mustWrite(t, ctx, f.s, "a", []records.Input{put("r", fmt.Sprint(i))}, false, fmt.Sprint(i))
			}
			p := publisher(t, ctx, f)
			db := postgres(t)
			switch kind {
			case "gap":
				if _, err := db.ExecContext(ctx, "DELETE FROM "+f.ns+".outbox WHERE tenant='a' AND sequence=2"); err != nil {
					t.Fatal(err)
				}
			case "body":
				if _, err := db.ExecContext(ctx, "UPDATE "+f.ns+".outbox SET body=convert_to('{}','UTF8'),bytes=2 WHERE tenant='a' AND sequence=2"); err != nil {
					t.Fatal(err)
				}
			case "marker":
				work, stop := context.WithCancel(ctx)
				p.Observe = func(stage string) {
					if stage == "after_lake_commit" {
						stop()
					}
				}
				if _, err := p.PublishWindow(work, "a"); err == nil {
					t.Fatal("expected interrupted acknowledgment")
				}
				stop()
				runSQL(t, ctx, f.lake, "UPDATE lake.applied_batches SET hash='damaged' WHERE sequence=2")
				p = publisher(t, ctx, f)
			}
			if _, err := p.PublishWindow(ctx, "a"); !errors.Is(err, authority.ErrInvariant) {
				t.Fatal("accepted corrupt window", err)
			}
			status, err := f.s.Status(ctx, "a")
			if err != nil || status.Published != 0 || status.PendingBatches != 3 {
				t.Fatal("corrupt evidence acknowledged", status, err)
			}
		})
	}
}
