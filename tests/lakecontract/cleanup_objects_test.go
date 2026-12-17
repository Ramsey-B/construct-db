package lakecontract

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"jsonstorage/internal/lakerecords"
)

// Fixture-only SigV4 requests, using the public synthetic local test account.
// Production deletion uses the maintained AWS SDK in the maintenance executable.
func cleanupS3(ctx context.Context, method, resource string, body []byte) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://minio:9000"+resource, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	// SigV4 percent-encodes partition '=' characters too (net/url's default
	// EscapedPath intentionally leaves some RFC path characters unescaped).
	parts := strings.Split(req.URL.Path, "/")
	for i, p := range parts {
		parts[i] = strings.ReplaceAll(url.QueryEscape(p), "+", "%20")
	}
	req.URL.RawPath = strings.Join(parts, "/")
	hash := func(b []byte) string { v := sha256.Sum256(b); return hex.EncodeToString(v[:]) }
	mac := func(key []byte, s string) []byte {
		m := hmac.New(sha256.New, key)
		_, _ = m.Write([]byte(s))
		return m.Sum(nil)
	}
	now := time.Now().UTC()
	date, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
	payload := hash(body)
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payload)
	signed := "host;x-amz-content-sha256;x-amz-date"
	canonical := method + "\n" + req.URL.EscapedPath() + "\n" + req.URL.Query().Encode() + "\n" + "host:" + req.URL.Host + "\nx-amz-content-sha256:" + payload + "\nx-amz-date:" + stamp + "\n\n" + signed + "\n" + payload
	scope := date + "/us-east-1/s3/aws4_request"
	key := mac(mac(mac(mac([]byte("AWS4lake-local-test-password"), date), "us-east-1"), "s3"), "aws4_request")
	sig := hex.EncodeToString(mac(key, "AWS4-HMAC-SHA256\n"+stamp+"\n"+scope+"\n"+hash([]byte(canonical))))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=lake-local/"+scope+", SignedHeaders="+signed+", Signature="+sig)
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	return resp.StatusCode, resp.Header, b, err
}

func cleanupResource(p string) string { u, _ := url.Parse(p); return "/" + u.Host + u.EscapedPath() }

func cleanupObjectCommand(t *testing.T, warehouse, endpoint string) *lakerecords.MaintenanceCommand {
	t.Helper()
	binary := os.Getenv("LAKE_MAINTENANCE_BINARY")
	if binary == "" {
		t.Fatal("explicit reclamation binary required")
	}
	cmd, err := lakerecords.NewMaintenanceCommand(lakerecords.MaintenanceCommandConfig{Binary: binary, Catalog: "http://catalog:8181/catalog", Warehouse: warehouse, Namespace: "generic", Env: append(os.Environ(), "LAKE_MAINTENANCE_S3_ENDPOINT="+endpoint, "LAKE_MAINTENANCE_S3_REGION=us-east-1", "LAKE_MAINTENANCE_S3_KEY=lake-local", "LAKE_MAINTENANCE_S3_SECRET=lake-local-test-password", "GOMAXPROCS=2")}, lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Close() })
	return cmd
}

type checkpointHook struct {
	lakerecords.CleanupObjectExecutor
	verified chan struct{}
	release  <-chan struct{}
}

func TestLakeCleanupProgressMigration(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_OBJECTS") != "1" {
		t.Skip("explicit cleanup migration gate")
	}
	db := queueControl(t)
	for _, c := range []struct {
		wire string
		want int
	}{{`{"Objects":{"Objects":null}}`, 0}, {`{"Objects":{"Objects":[]}}`, 0}, {`{"Objects":{"Objects":[{"Path":"p","VersionID":"v"}]}}`, 1}} {
		var got int
		if err := db.QueryRow(`SELECT COALESCE(jsonb_array_length(NULLIF($1::jsonb->'Objects'->'Objects','null'::jsonb)),0)`, c.wire).Scan(&got); err != nil || got != c.want {
			t.Fatal("legacy settled counter", got, err)
		}
	}
}

func (h checkpointHook) DeleteObjects(ctx context.Context, j lakerecords.CleanupJob, count int) error {
	if err := h.CleanupObjectExecutor.DeleteObjects(ctx, j, count); err != nil {
		return err
	}
	close(h.verified)
	select {
	case <-h.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestLakeCleanupObjects(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_CLEANUP_OBJECTS") != "1" {
		t.Skip("explicit isolated versioned-bucket reclamation gate")
	}
	for _, mode := range []string{"response-loss", "killed-dispatch", "automatic", "checkpoint", "stale-checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			bucket := fmt.Sprintf("cleanup-version-%d", time.Now().UnixNano())
			code, _, b, err := cleanupS3(ctx, "PUT", "/"+bucket, nil)
			if err != nil || code != 200 {
				t.Fatal("new bucket", code, string(b), err)
			}
			// Only this new bucket changes settings. All prior fixtures stay intact.
			code, _, b, err = cleanupS3(ctx, "PUT", "/"+bucket+"?versioning=", []byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
			if err != nil || code != 200 {
				t.Fatal("versioning", code, string(b), err)
			}
			t.Setenv("LAKE_TEST_BUCKET", bucket)
			warehouse, store, a, c, ids := scopedFixture(t, 0)
			cmd := handoffCommand(t, warehouse, "http://catalog:8181/catalog", nil)
			if _, err = a.RequestMaintenance(ctx, c, 0, lakerecords.MaintenanceSpec{Version: 1, Kind: "data", SpecID: 0, Bucket: 0}); err != nil {
				t.Fatal(err)
			}
			if worked, e := a.MaintenanceStep(ctx, cmd); !worked || e != nil {
				t.Fatal(worked, e)
			}
			base := batchState(t, warehouse)
			want := compactRows(t, warehouse, base)
			reader := lakeQueryReader(t, a, warehouse, lakerecords.QueryReaderOptions{ProtectCuts: true})
			cut, err := reader.Capture(ctx, c.TenantID, []string{c.CollectionID}, nil)
			if err != nil {
				t.Fatal(err)
			}
			engine, err := recordOpener(warehouse)(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer engine.Close()
			drops := func(p string, current int64) []int64 {
				t.Helper()
				rows, e := engine.QueryContext(ctx, `SELECT snapshot_id FROM iceberg_snapshots(?) WHERE snapshot_id != ?`, p, current)
				if e != nil {
					t.Fatal(e)
				}
				defer rows.Close()
				var out []int64
				for rows.Next() {
					var id int64
					if e = rows.Scan(&id); e != nil {
						t.Fatal(e)
					}
					out = append(out, id)
				}
				if rows.Err() != nil {
					t.Fatal(rows.Err())
				}
				return out
			}
			r, err := a.ReserveRetention(ctx, c, 0, lakerecords.RetentionOptions{ProtectMutations: true})
			if err != nil {
				t.Fatal(err)
			}
			job, err := a.PrepareCleanup(ctx, r, lakeQueryLoader(t, warehouse), drops(base.path, base.snapshot), lakerecords.CleanupOptions{VersionedObjects: true})
			if err != nil || len(job.Selection.CandidateFiles) != 2 {
				t.Fatal(job, err)
			}
			if _, e := a.ExpireCleanup(ctx, r, cmd); !errors.Is(e, lakerecords.ErrBackpressure) || batchState(t, warehouse).path != base.path {
				t.Fatal("expiration bypassed identity prerequisite", e)
			}
			var deletes atomic.Int32
			var blockedVersion atomic.Value
			blockedVersion.Store("")
			var deleteCounts sync.Map
			entered, release, forwarded := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			var unblockOnce sync.Once
			unblock := func() { unblockOnce.Do(func() { close(release) }) }
			defer unblock()
			proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				first := req.Method == "DELETE" && deletes.Add(1) == 1
				if req.Method == "DELETE" {
					id := req.URL.Query().Get("versionId")
					counter, _ := deleteCounts.LoadOrStore(id, &atomic.Int32{})
					counter.(*atomic.Int32).Add(1)
					if id == blockedVersion.Load().(string) {
						w.WriteHeader(403)
						return
					}
				}
				if req.Method == "DELETE" && (req.URL.Query().Get("versionId") == "" || req.URL.Query().Get("versionId") == "null") {
					t.Error("unfenced DELETE dispatched")
					w.WriteHeader(400)
					return
				}
				if first && mode == "killed-dispatch" {
					close(entered)
					select {
					case <-release:
					case <-ctx.Done():
					}
				}
				// Simulates storage/network accepting a dispatched request after the
				// sender is killed. Do not inherit the disconnected client's context.
				forward := req.Clone(ctx)
				forward.RequestURI = ""
				forward.URL.Scheme = "http"
				forward.URL.Host = "minio:9000"
				resp, e := http.DefaultTransport.RoundTrip(forward)
				if first && mode == "killed-dispatch" {
					if e == nil && resp.StatusCode != 204 {
						e = fmt.Errorf("delayed delete status %d", resp.StatusCode)
					}
					forwarded <- e
				}
				if e != nil {
					w.WriteHeader(502)
					return
				}
				defer resp.Body.Close()
				if first && mode == "response-loss" {
					w.WriteHeader(503)
					return
				}
				for k, v := range resp.Header {
					w.Header()[k] = v
				}
				w.WriteHeader(resp.StatusCode)
				_, _ = io.Copy(w, resp.Body)
			}))
			defer proxy.Close()
			// Ensure blocked handler releases before httptest.Close even on failure.
			defer unblock()
			objectCmd := cleanupObjectCommand(t, warehouse, proxy.URL)
			cfg, err := pgx.ParseConfig("postgres://lake:lake-local-test@postgres:5432/lake_control?sslmode=disable")
			if err != nil {
				t.Fatal(err)
			}
			fault := &ownerFaultConnector{Connector: stdlib.GetConnector(*cfg)}
			faultDB := sql.OpenDB(fault)
			defer faultDB.Close()
			faultA, err := lakerecords.NewAdmission(faultDB, store, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			fault.armed.Store(15)
			if mode == "automatic" {
				runCtx, stop := context.WithCancel(ctx)
				defer stop()
				done := make(chan error, 2)
				var lost atomic.Int32
				observe := func(e error) {
					if errors.Is(e, errOwnerReply) {
						lost.Add(1)
					} else {
						t.Log("automatic retry", e)
					}
				}
				go func() { done <- faultA.RunCleanupObjects(runCtx, objectCmd, 10*time.Millisecond, observe) }()
				go func() { done <- a.RunCleanupMetadata(runCtx, cmd, 10*time.Millisecond, observe) }()
				defer func() { stop(); <-done; <-done }()
				for {
					j, e := a.CleanupJob(ctx, c)
					if e != nil {
						t.Fatal(e)
					}
					if j.State == "settled" && lost.Load() == 1 {
						job = j
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					case <-time.After(10 * time.Millisecond):
					}
				}
				for _, o := range job.Objects.Objects {
					code, _, _, e := cleanupS3(ctx, "HEAD", cleanupResource(o.Path)+"?versionId="+url.QueryEscape(o.VersionID), nil)
					if e != nil || code != 404 {
						t.Fatal("automatic reclaim", code, e)
					}
				}
				assertCompactRows(t, warehouse, base, want)
				assertCompactRows(t, warehouse, batchState(t, warehouse), want)
				if e := reader.ReleaseCut(ctx, cut); e != nil {
					t.Fatal(e)
				}
				w := newQueueWrite(t, a, c, ids[0][1], `{"after":"automatic-cleanup"}`)
				publishQueue(t, a, w)
				got, e := store.Get(ctx, w.Key)
				if e != nil || !bytes.Equal(got.Raw, w.Raw) {
					t.Fatal("automatic publication", e)
				}
				t.Logf("CLEANUP_OBJECT_RESULT warehouse=%s bucket=%s mode=%s versions_reclaimed=2 exact_held=true subsequent_write=true automatic_binding_expiration_deletion=true lost_binding_reply=true", warehouse, bucket, mode)
				return
			}
			if _, e := faultA.BindCleanupObjects(ctx, r, objectCmd); !errors.Is(e, errOwnerReply) {
				t.Fatal("lost binding commit", e)
			}
			restarted, err := lakerecords.NewAdmission(queueControl(t), store, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			job, err = restarted.BindCleanupObjects(ctx, r, objectCmd)
			if err != nil || job.Objects == nil || len(job.Objects.Objects) != 2 {
				t.Fatal("durable binding", job, err)
			}
			if _, e := a.ReclaimCleanup(ctx, c, r.Generation, objectCmd); !errors.Is(e, lakerecords.ErrConflict) || deletes.Load() != 0 {
				t.Fatal("premature delete", e)
			}
			if _, err = a.ExpireCleanup(ctx, r, cmd); err != nil {
				t.Fatal(err)
			}
			if _, e := a.BindCleanupObjects(ctx, r, objectCmd); !errors.Is(e, lakerecords.ErrConflict) {
				t.Fatal("late identity binding", e)
			}
			if err = a.ReleaseRetention(ctx, r); err != nil {
				t.Fatal(err)
			}
			old := job.Objects.Objects[0]
			code, _, original, err := cleanupS3(ctx, "GET", cleanupResource(old.Path), nil)
			if err != nil || code != 200 {
				t.Fatal("original candidate", code, string(original), err)
			}
			var newer string
			var lateDone chan error
			lateRelease := make(chan struct{})
			var lateOnce sync.Once
			finishLate := func() { lateOnce.Do(func() { close(lateRelease) }) }
			defer finishLate()
			if mode == "response-loss" {
				fault.armed.Store(16)
				if _, e := faultA.ReclaimCleanup(ctx, c, r.Generation, objectCmd); !errors.Is(e, errOwnerReply) || deletes.Load() != 0 {
					t.Fatal("lost dispatch must not send", e, deletes.Load())
				}
				if _, e := a.ReclaimCleanup(ctx, c, r.Generation, objectCmd); e == nil || deletes.Load() != 1 {
					t.Fatal("delete response not lost", e, deletes.Load())
				}
			} else if mode == "killed-dispatch" {
				attempt, stop := context.WithCancel(ctx)
				done := make(chan error, 1)
				go func() { _, e := a.ReclaimCleanup(attempt, c, r.Generation, objectCmd); done <- e }()
				select {
				case <-entered:
				case <-ctx.Done():
					stop()
					t.Fatal(ctx.Err())
				}
				stop() // CommandContext kills and Run reaps the actual executor.
				select {
				case e := <-done:
					if e == nil {
						t.Fatal("killed executor succeeded")
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				code, h, b, e := cleanupS3(ctx, "PUT", cleanupResource(old.Path), original)
				newer = h.Get("X-Amz-Version-Id")
				if e != nil || code != 200 || newer == "" || newer == old.VersionID {
					t.Fatal("identical-content replacement", code, string(b), e)
				}
			} else if mode == "checkpoint" {
				fault.armed.Store(18)
				if _, e := faultA.ReclaimCleanup(ctx, c, r.Generation, objectCmd); !errors.Is(e, errOwnerReply) {
					t.Fatal("lost partial checkpoint reply", e)
				}
				restarted, e := lakerecords.NewAdmission(queueControl(t), store, warehouse)
				if e != nil {
					t.Fatal(e)
				}
				j, e := restarted.CleanupJob(ctx, c)
				if e != nil || j.CompletedObjects != 1 || j.State != "deleting" {
					t.Fatal("checkpoint reconstruction", j.CompletedObjects, e)
				}
				blockedVersion.Store(job.Objects.Objects[1].VersionID)
				for attempt := 0; attempt < 3; attempt++ {
					if _, e = restarted.ReclaimCleanup(ctx, c, r.Generation, objectCmd); e == nil {
						t.Fatal("blocked tail succeeded")
					}
				}
				counter, _ := deleteCounts.Load(old.VersionID)
				if counter.(*atomic.Int32).Load() != 1 {
					t.Fatal("completed prefix replayed")
				}
				j, e = restarted.CleanupJob(ctx, c)
				if e != nil || j.CompletedObjects != 1 {
					t.Fatal("failed tail advanced", j.CompletedObjects, e)
				}
				blockedVersion.Store("")
			} else if mode == "stale-checkpoint" {
				verified := make(chan struct{})
				lateDone = make(chan error, 1)
				hook := checkpointHook{objectCmd, verified, lateRelease}
				go func() { _, e := a.ReclaimCleanup(ctx, c, r.Generation, hook); lateDone <- e }()
				select {
				case <-verified:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			// Reads and publication remain available during uncertain deletion.
			assertCompactRows(t, warehouse, batchState(t, warehouse), want)
			w := newQueueWrite(t, a, c, ids[0][1], `{"after":"reclamation"}`)
			publishQueue(t, a, w)
			got, e := store.Get(ctx, w.Key)
			if e != nil || !bytes.Equal(got.Raw, w.Raw) {
				t.Fatal("concurrent publication", e)
			}
			fault.armed.Store(17)
			runCtx, stop := context.WithCancel(ctx)
			done := make(chan error, 1)
			var lost atomic.Int32
			go func() {
				done <- faultA.RunCleanupObjects(runCtx, objectCmd, 10*time.Millisecond, func(e error) {
					if errors.Is(e, errOwnerReply) {
						lost.Add(1)
					}
				})
			}()
			for {
				j, e := a.CleanupJob(ctx, c)
				if e != nil {
					stop()
					<-done
					t.Fatal(e)
				}
				if j.State == "settled" && lost.Load() == 1 {
					break
				}
				select {
				case <-ctx.Done():
					stop()
					<-done
					t.Fatal(ctx.Err())
				case <-time.After(10 * time.Millisecond):
				}
			}
			stop()
			<-done
			if mode == "checkpoint" {
				counter, _ := deleteCounts.Load(old.VersionID)
				if counter.(*atomic.Int32).Load() != 1 {
					t.Fatal("automatic recovery replayed completed prefix")
				}
			}
			for _, o := range job.Objects.Objects {
				code, _, _, e := cleanupS3(ctx, "HEAD", cleanupResource(o.Path)+"?versionId="+url.QueryEscape(o.VersionID), nil)
				if e != nil || code != 404 {
					t.Fatal("obsolete version not reclaimed", code, e)
				}
			}
			assertCompactRows(t, warehouse, base, want)
			cat := lakerecords.QueryCatalog{Tenant: c.TenantID, Collections: map[string]lakerecords.QueryCollection{c.CollectionID: {}}}
			result, e := reader.Execute(ctx, cut, cat, lakerecords.QueryPlan{Collection: c.CollectionID, Mode: "count", Output: "left"}, lakerecords.QueryLimits{Rows: 10, Bytes: 4096})
			if e != nil || result.Count != 63 {
				t.Fatal("held protected read", result, e)
			}
			if err = reader.ReleaseCut(ctx, cut); err != nil {
				t.Fatal(err)
			}
			current := batchState(t, warehouse)
			next, err := a.ReserveRetention(ctx, c, r.Generation, lakerecords.RetentionOptions{ProtectMutations: true})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.PrepareCleanup(ctx, next, lakeQueryLoader(t, warehouse), drops(current.path, current.snapshot)); err != nil {
				t.Fatal("settled slot not reusable", err)
			}
			if mode == "stale-checkpoint" {
				finishLate()
				select {
				case e := <-lateDone:
					if !errors.Is(e, lakerecords.ErrConflict) {
						t.Fatal("stale checkpoint not fenced", e)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if mode == "killed-dispatch" {
				unblock()
				select {
				case e := <-forwarded:
					if e != nil {
						t.Fatal(e)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				code, h, raw, e := cleanupS3(ctx, "GET", cleanupResource(old.Path), nil)
				if e != nil || code != 200 || h.Get("X-Amz-Version-Id") != newer || !bytes.Equal(raw, original) {
					t.Fatal("late delete damaged replacement", code, e)
				}
			}
			if _, e := a.ReclaimCleanup(ctx, c, r.Generation, objectCmd); !errors.Is(e, lakerecords.ErrConflict) {
				t.Fatal("old generation revived", e)
			}
			j, e := a.CleanupJob(ctx, c)
			if e != nil || j.State != "prepared" || j.Selection.Generation != next.Generation || j.CompletedObjects != 0 {
				t.Fatal("late attempt damaged new slot", j.State, e)
			}
			if e = a.CancelCleanup(ctx, next); e != nil {
				t.Fatal(e)
			}
			if e = a.ReleaseRetention(ctx, next); e != nil {
				t.Fatal(e)
			}
			t.Logf("CLEANUP_OBJECT_RESULT warehouse=%s bucket=%s mode=%s versions_reclaimed=2 exact_held=true concurrent_write=true automatic_recovery=true slot_reused=true", warehouse, bucket, mode)
		})
	}
}
