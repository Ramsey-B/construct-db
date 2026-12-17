package lakecontract

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
	"jsonstorage/internal/schemacatalog"
	"jsonstorage/internal/schemapg"
)

type refreshStopRepository struct {
	*schemapg.Repository
	stop bool
}

func (r *refreshStopRepository) SaveRangeUnit(ctx context.Context, id string, revision int64, v schemacatalog.RangeUnit) error {
	if err := r.Repository.SaveRangeUnit(ctx, id, revision, v); err != nil {
		return err
	}
	if r.stop {
		r.stop = false
		// The contribution and native inventory are durable. No engine execution
		// is active here; the crash tests job retention, not abandoned query uses.
		fmt.Println("REFRESH_CHECKPOINT")
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

type refreshStopSource struct {
	*lakerecords.SchemaSource
	cancel context.CancelFunc
}

func (s *refreshStopSource) FinishRefresh(ctx context.Context, w schemacatalog.RefreshWork, complete bool, delay time.Duration) error {
	err := s.SchemaSource.FinishRefresh(ctx, w, complete, delay)
	fmt.Printf("REFRESH_FINISH complete=%t version=%d attempt=%d error=%v\n", complete, w.Version, w.Attempt, err)
	s.cancel() // One real worker claim, including the real 45-second deadline.
	return err
}

func TestLakeSchemaRefreshChild(t *testing.T) {
	warehouse, mode := os.Getenv("LAKE_REFRESH_CHILD"), os.Getenv("LAKE_REFRESH_MODE")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit worker child only")
	}
	db := queueControl(t)
	store, err := lakerecords.New(recordOpener(warehouse), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(db, store, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	source, _ := lakerecords.NewSchemaSource(reader)
	repo, _ := schemapg.New(db, warehouse)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc, err := schemacatalog.New(&refreshStopSource{source, cancel}, &refreshStopRepository{repo, mode != "finish"}, jsonprofile.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = svc.Run(ctx, 10*time.Millisecond, func(_ jsonprofile.Collection, e error) {
		if mode == "finish" || !errors.Is(e, context.DeadlineExceeded) {
			t.Errorf("refresh error: %v", e)
		}
	}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

type refreshChild struct {
	cmd   *exec.Cmd
	lines chan string
	done  chan error
}

func startRefreshChild(t *testing.T, warehouse, mode string) *refreshChild {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	c := &refreshChild{cmd: exec.Command(executable, "-test.run", "^TestLakeSchemaRefreshChild$", "-test.v", "-test.timeout", "75s"), lines: make(chan string, 64), done: make(chan error, 1)}
	c.cmd.Env = append(os.Environ(), "LAKE_REFRESH_CHILD="+warehouse, "LAKE_REFRESH_MODE="+mode)
	pipe, err := c.cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	c.cmd.Stderr = c.cmd.Stdout
	if err = c.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		scanner := bufio.NewScanner(pipe)
		for scanner.Scan() {
			c.lines <- scanner.Text()
		}
		close(c.lines)
		c.done <- c.cmd.Wait()
	}()
	t.Cleanup(func() { _ = c.cmd.Process.Kill() })
	return c
}

func (c *refreshChild) await(t *testing.T, prefix string) string {
	t.Helper()
	timer := time.NewTimer(65 * time.Second)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-c.lines:
			if !ok {
				t.Fatalf("worker exited before %s", prefix)
			}
			t.Log(line)
			if strings.HasPrefix(line, prefix) {
				return line
			}
		case <-timer.C:
			t.Fatalf("worker never reached %s", prefix)
		}
	}
}

// Finite acceptance: actual deadline, SIGKILL, actual lease expiry, fresh-process
// resumption, exact old/latest schemas, concurrent publication/read and retention.
func TestLakeSchemaRefreshRecovery(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, mode := range []string{"deadline", "crash"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			warehouse, db, store, a, c := queueFixture(t)
			t.Logf("warehouse=%s mode=%s", warehouse, mode)
			docs := []string{`{"n":1,"tags":[{"id":"one"}]}`, `{"n":2,"old_only":true,"tags":[{"id":"two"}]}`}
			for i, raw := range docs {
				publishQueue(t, a, newQueueWrite(t, a, c, fmt.Sprint(i), raw))
			}
			repo, _ := schemapg.New(db, warehouse)
			if err := repo.Init(ctx); err != nil {
				t.Fatal(err)
			}
			child := startRefreshChild(t, warehouse, mode)
			child.await(t, "REFRESH_CHECKPOINT")
			var version, attempt, build int64
			var job []byte
			var lease time.Time
			if err := db.QueryRow(`SELECT job_version,attempt,job,lease_until FROM lake_admission.schema_work WHERE namespace=$1`, warehouse).Scan(&version, &attempt, &job, &lease); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow(`SELECT build FROM lake_admission.schema_inventory_heads WHERE namespace=$1`, warehouse).Scan(&build); err != nil {
				t.Fatal(err)
			}
			var captured struct {
				Source   jsonprofile.Source        `json:"source"`
				Snapshot lakerecords.TableSnapshot `json:"snapshot"`
			}
			if err := json.Unmarshal(job, &captured); err != nil {
				t.Fatal(err)
			}
			reader, err := lakerecords.NewQueryReader(a, lakeQueryLoader(t, warehouse), lakerecords.QueryReaderOptions{ProtectCuts: true, ReuseEngine: true})
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			source, _ := lakerecords.NewSchemaSource(reader)
			// Keep the old source live while records change; no schema-readiness wait.
			latest := []string{`{"n":11,"new_only":"yes"}`, docs[1]}
			publishQueue(t, a, newQueueWrite(t, a, c, "0", latest[0]))
			fresh, err := source.Open(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[string]bool{}
			complete, err := fresh.Walk(ctx, 10, func(raw []byte) error { seen[string(raw)] = true; return nil })
			if err != nil || !complete || len(seen) != 2 || !seen[latest[0]] || !seen[latest[1]] {
				t.Fatal("current read blocked/wrong", seen, err)
			}
			if err = fresh.Close(); err != nil {
				t.Fatal(err)
			}
			// Another collection can finish while this one's claim is interrupted.
			other := jsonprofile.Collection{TenantID: c.TenantID, CollectionID: "other-refresh"}
			if err = store.EnsureCollection(ctx, other); err != nil {
				t.Fatal(err)
			}
			publishQueue(t, a, newQueueWrite(t, a, other, "x", `{"unrelated":true}`))
			w, found, err := source.ClaimRefresh(ctx, false)
			if err != nil || !found || w.Collection != other {
				t.Fatal("other collection starved", w, found, err)
			}
			otherCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			otherSnap, err := source.OpenRefresh(otherCtx, w)
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			otherProfile, _ := jsonprofile.New(otherSnap.Identity(), jsonprofile.DefaultLimits())
			complete, err = otherSnap.Walk(otherCtx, 10, otherProfile.Observe)
			if err != nil || !complete {
				cancel()
				t.Fatal(err)
			}
			if _, err = repo.Replace(otherCtx, 0, otherProfile.SummaryWithExamples()); err != nil {
				cancel()
				t.Fatal(err)
			}
			_ = otherSnap.Close()
			cancel()
			if err = source.FinishRefresh(ctx, w, true, 0); err != nil {
				t.Fatal(err)
			}
			// A reservation must retain the old snapshot even after its worker dies.
			reservation, err := a.ReserveRetention(ctx, c, 0)
			if err != nil {
				t.Fatal(err)
			}
			protected := false
			for _, s := range reservation.Protected {
				protected = protected || s.TableUUID == captured.Snapshot.TableUUID && s.SnapshotID == captured.Snapshot.SnapshotID && s.MetadataLocation == captured.Snapshot.MetadataLocation
			}
			if !protected {
				t.Fatal("captured snapshot not protected", reservation)
			}
			if err = a.ReleaseRetention(ctx, reservation); err != nil {
				t.Fatal(err)
			}
			if mode == "crash" {
				if err = child.cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				if err = <-child.done; err == nil {
					t.Fatal("worker did not crash")
				}
				// PostgreSQL owns lease time. A local timer is not evidence that
				// its clock has crossed the deadline (VM clocks may be adjusted).
				// Do not alter the lease or shorten the production deadline.
				wait, stop := context.WithTimeout(ctx, 70*time.Second)
				ticker := time.NewTicker(100 * time.Millisecond)
				for {
					var expired bool
					var now time.Time
					if err = db.QueryRowContext(wait, `SELECT lease_until<=clock_timestamp(),clock_timestamp() FROM lake_admission.schema_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.collection=$2`, warehouse, c.CollectionID).Scan(&expired, &now); err != nil {
						stop()
						ticker.Stop()
						t.Fatal(err)
					}
					if expired {
						t.Logf("server lease expired: captured_until=%s server_now=%s", lease.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
						break
					}
					select {
					case <-wait.Done():
						stop()
						ticker.Stop()
						t.Fatal("lease did not expire", wait.Err())
					case <-ticker.C:
					}
				}
				stop()
				ticker.Stop()
			} else {
				line := child.await(t, "REFRESH_FINISH")
				if !strings.Contains(line, "complete=false") || !strings.HasSuffix(line, "error=<nil>") {
					t.Fatal(line)
				}
				if err = <-child.done; err != nil {
					t.Fatal(err)
				}
			}
			oldWork := schemacatalog.RefreshWork{Collection: c, Version: version, Attempt: attempt}
			assertProfile := func(raw []string, identity jsonprofile.Source) {
				t.Helper()
				g, e := repo.Load(ctx, c)
				if e != nil {
					t.Fatal(e)
				}
				if g.Profile.Source != identity {
					t.Fatal("wrong schema source", g.Profile.Source, identity)
				}
				p, _ := jsonprofile.New(identity, jsonprofile.DefaultLimits())
				for _, v := range raw {
					if e = p.Observe([]byte(v)); e != nil {
						t.Fatal(e)
					}
				}
				want, _ := json.Marshal(p.SummaryWithExamples())
				got, _ := json.Marshal(g.Profile)
				if string(want) != string(got) {
					t.Fatalf("schema differs from exact raw oracle\nwant=%s\ngot=%s", want, got)
				}
			}
			resumed := startRefreshChild(t, warehouse, "finish")
			line := resumed.await(t, "REFRESH_FINISH")
			if !strings.Contains(line, fmt.Sprintf("complete=true version=%d", version)) || !strings.HasSuffix(line, "error=<nil>") {
				t.Fatal(line)
			}
			if err = <-resumed.done; err != nil {
				t.Fatal(err)
			}
			if err = source.FinishRefresh(ctx, oldWork, true, 0); !errors.Is(err, schemacatalog.ErrConflict) {
				t.Fatal("superseded attempt completed", err)
			}
			assertProfile(docs, captured.Source)
			var resumedBuild, requested, completed int64
			if err = db.QueryRow(`SELECT h.build FROM lake_admission.schema_inventory_heads h JOIN lake_admission.collections c USING(namespace,scope) WHERE h.namespace=$1 AND c.collection=$2`, warehouse, c.CollectionID).Scan(&resumedBuild); err != nil || resumedBuild != build {
				t.Fatal("inventory restarted", build, resumedBuild, err)
			}
			if err = db.QueryRow(`SELECT requested,completed FROM lake_admission.schema_work w JOIN lake_admission.collections c USING(namespace,scope) WHERE w.namespace=$1 AND c.collection=$2`, warehouse, c.CollectionID).Scan(&requested, &completed); err != nil || completed != version || requested <= completed {
				t.Fatal("newer work acknowledged", requested, completed, err)
			}
			reservation, err = a.ReserveRetention(ctx, c, reservation.Generation)
			if err != nil || len(reservation.Protected) != 0 {
				t.Fatal("retention not cleaned up", reservation, err)
			}
			if err = a.ReleaseRetention(ctx, reservation); err != nil {
				t.Fatal(err)
			}
			latestChild := startRefreshChild(t, warehouse, "finish")
			line = latestChild.await(t, "REFRESH_FINISH")
			if !strings.Contains(line, fmt.Sprintf("complete=true version=%d", requested)) || !strings.HasSuffix(line, "error=<nil>") {
				t.Fatal(line)
			}
			if err = <-latestChild.done; err != nil {
				t.Fatal(err)
			}
			fresh, err = source.Open(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			assertProfile(latest, fresh.Identity())
			if err = fresh.Close(); err != nil {
				t.Fatal(err)
			}
			t.Logf("PASS original_version=%d latest_version=%d inventory_build=%d: exact old/latest schema, durable reuse, current read/write, second collection and cleanup", version, requested, build)
		})
	}
}
