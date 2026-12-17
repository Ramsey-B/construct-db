package architecture

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"jsonstorage/internal/authority"
	"jsonstorage/internal/records"
)

func poolFixture(t *testing.T, ctx context.Context) (fixture, *authority.Publisher, *authority.ReaderGuard, authority.ReaderProcess, authority.ReaderQuery) {
	t.Helper()
	f := authorityFixture(t, ctx, authority.DefaultLimits())
	if err := authority.InitializeReaderGuard(ctx, f.s, 1); err != nil {
		t.Fatal(err)
	}
	p := publisher(t, ctx, f)
	for _, tenant := range []string{"a", "b"} {
		raw, _ := loadDocument(tenant, 0, 0)
		mustWrite(t, ctx, f.s, tenant, []records.Input{loadInput("r", raw), loadInput("anchor", `{"values":[{"n":`+exactValue+`}]}`)}, false, "seed")
		drain(t, ctx, p, tenant)
	}
	spec, _ := dedicatedWorker(t, ctx, f)
	g, err := authority.OpenReaderGuard(ctx, f.s, authority.DefaultReaderGuardConfig())
	if err != nil {
		t.Fatal(err)
	}
	q := authority.ReaderQuery{Scopes: []authority.ReaderQueryScope{{Alias: "items", Selector: authority.MetadataSelector{"loadset": "items"}}}, Operations: []authority.ReaderQueryOperation{{Kind: "numeric_matches", Scope: "items", FieldPath: `$["values"][*]["n"]`, Operator: "eq", Number: exactValue}}}
	return f, p, g, spec, q
}

func poolQuery(ctx context.Context, p *authority.ReaderPool, tenant string, q authority.ReaderQuery) (authority.ReaderQueryResult, error) {
	work, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return p.Query(work, tenant, q)
}

func TestAuthorityReaderGuardPoolReuse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	f, p, g, spec, q := poolFixture(t, ctx)
	client, err := authority.NewReaderPool(g, spec, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	cold, warm := 0, 0
	for i := 0; i < 34; i++ {
		if i == 10 {
			mustWrite(t, ctx, f.s, "a", []records.Input{{RecordID: "r"}}, true, "delete")
			drain(t, ctx, p, "a")
		}
		if i == 11 {
			raw, _ := loadDocument("a", 0, 0)
			mustWrite(t, ctx, f.s, "a", []records.Input{loadInput("r", raw)}, false, "recreate")
			drain(t, ctx, p, "a")
		}
		r, err := poolQuery(ctx, client, "a", q)
		want := 3
		if i == 10 {
			want = 1
		}
		status, e := f.s.Status(ctx, "a")
		if err != nil || e != nil || len(r.Scopes) != 1 || r.Scopes[0].Snapshot != snapshotKey(f.binding, "a", status.Published) || len(r.Operations) != 1 || len(r.Operations[0].Matches) != want {
			t.Fatal("stale/incorrect reused snapshot", i, r, err, e)
		}
		if r.Timing == nil {
			t.Fatal("missing worker timing")
		}
		if r.Timing.EngineSetupMS > 0 {
			cold++
		} else {
			warm++
		}
	}
	if cold < 2 || warm < 25 {
		t.Fatal("engine not reused and recycled", cold, warm)
	}
	r, err := poolQuery(ctx, client, "b", q)
	if err != nil || len(r.Operations[0].Matches) != 1 || r.Timing.EngineSetupMS == 0 {
		t.Fatal("tenant engine was reused across tenants", r, err)
	}
	if err = client.Close(); err != nil {
		t.Fatal(err)
	}
	d, err := g.BeginDrain(ctx)
	if err != nil {
		t.Fatal(err)
	}
	status, err := g.DrainStatus(ctx, d)
	if err != nil || !status.Quiescent || status.Registered != 0 {
		t.Fatal(status, err)
	}
	if err = g.EndDrain(ctx, d); err != nil {
		t.Fatal(err)
	}
	t.Logf("POOL_REUSE_RESULT cold=%d warm=%d fresh_snapshots=true tenant_switch_restarts=true close_drains=true", cold, warm)
}

// Resolve only the actual trusted direct child in this isolated test container.
func pooledWorkerPID(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	pid := 0
	for _, entry := range entries {
		n, e := strconv.Atoi(entry.Name())
		if e != nil {
			continue
		}
		exe, e := os.Readlink(fmt.Sprintf("/proc/%d/exe", n))
		if e != nil || exe != "/usr/local/bin/json-reader" {
			continue
		}
		status, e := os.ReadFile(fmt.Sprintf("/proc/%d/status", n))
		if e != nil {
			continue
		}
		parent := false
		for _, line := range strings.Split(string(status), "\n") {
			fields := strings.Fields(line)
			if len(fields) == 2 && fields[0] == "PPid:" && fields[1] == strconv.Itoa(os.Getpid()) {
				parent = true
			}
		}
		if parent {
			if pid != 0 {
				t.Fatal("more than one pool worker")
			}
			pid = n
		}
	}
	if pid == 0 {
		t.Fatal("no direct pool worker")
	}
	return pid
}

func TestAuthorityReaderGuardPoolFaults(t *testing.T) {
	for _, mode := range []string{"stopped", "drain", "capacity", "release"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
			defer cancel()
			f, _, g, spec, q := poolFixture(t, ctx)
			client, err := authority.NewReaderPool(g, spec, 1)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if _, err = poolQuery(ctx, client, "a", q); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "stopped":
				pid := pooledWorkerPID(t)
				if err = syscall.Kill(pid, syscall.SIGSTOP); err != nil {
					t.Fatal(err)
				}
				short, stop := context.WithTimeout(ctx, 150*time.Millisecond)
				r, e := client.Query(short, "a", q)
				stop()
				if !errors.Is(e, context.DeadlineExceeded) || len(r.Scopes) != 0 {
					t.Fatal("paused query did not fail closed", r, e)
				}
				if err = syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					t.Fatal("stopped worker not reaped", err)
				}
				if _, err = poolQuery(ctx, client, "a", q); err != nil {
					t.Fatal("replacement worker failed", err)
				}
			case "drain":
				d, e := g.BeginDrain(ctx)
				if e != nil {
					t.Fatal(e)
				}
				s, e := g.DrainStatus(ctx, d)
				if e != nil || s.Quiescent || s.Registered != 1 {
					t.Fatal("idle worker was not protected", s, e)
				}
				if r, e := poolQuery(ctx, client, "a", q); e == nil || len(r.Scopes) != 0 {
					t.Fatal("reused worker accepted new query during drain", r, e)
				}
				s, e = g.DrainStatus(ctx, d)
				if e != nil || !s.Quiescent {
					t.Fatal("failed query did not release stopped worker", s, e)
				}
				if err = g.EndDrain(ctx, d); err != nil {
					t.Fatal(err)
				}
			case "capacity":
				other, e := authority.NewReaderPool(g, spec, 1)
				if e != nil {
					t.Fatal(e)
				}
				defer other.Close()
				if _, e = poolQuery(ctx, other, "a", q); !errors.Is(e, authority.ErrCapacity) {
					t.Fatal("cross-coordinator limit bypassed", e)
				}
				if err = client.Close(); err != nil {
					t.Fatal(err)
				}
				if _, e = poolQuery(ctx, other, "a", q); e != nil {
					t.Fatal("capacity rejection poisoned pool", e)
				}
			case "release":
				db := postgres(t)
				_, err = db.ExecContext(ctx, `CREATE FUNCTION `+f.ns+`.deny_release() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'synthetic release failure'; END $$; CREATE TRIGGER deny_release BEFORE DELETE ON `+f.ns+`.reader_registrations FOR EACH ROW EXECUTE FUNCTION `+f.ns+`.deny_release()`)
				if err != nil {
					t.Fatal(err)
				}
				if err = client.Close(); !errors.Is(err, authority.ErrReaderRelease) {
					t.Fatal("release failure hidden", err)
				}
				var count int
				if err = db.QueryRowContext(ctx, "SELECT count(*) FROM "+f.ns+".reader_registrations").Scan(&count); err != nil || count != 1 {
					t.Fatal("lost orphan protection", count, err)
				}
				// Keep the orphan row and failed fixture; no unsafe automatic repair.
			}
		})
	}
}
