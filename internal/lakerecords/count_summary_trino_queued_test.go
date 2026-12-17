package lakerecords

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
)

// Real coordinator registrations, real control/source holds, and a transport
// fault at the registration boundary. The proxy never fetches continuations.
func TestTrinoSummaryQueuedRegistrationRetirement(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("local Trino required")
	}
	for _, mode := range []string{"paused_before_post", "paused_after_post", "lost_post_reply", "success"} {
		t.Run(mode, func(t *testing.T) {
			ctx, a, cut := countControlFixture(t, 60*time.Second)
			base, err := trino.New(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = base.Query(ctx, "CREATE SCHEMA lake."+a.namespace); err != nil {
				t.Fatal(err)
			}
			s, err := a.BeginTrinoSummaryAdmission(ctx, cut.Coverage.Tenant, "lake", a.namespace, "queued-retirement")
			if err != nil {
				t.Fatal(err)
			}
			if _, err = a.AppendTrinoSummaryAdmission(ctx, s.ID, 0, []FieldValueCut{cut}); err != nil {
				t.Fatal(err)
			}
			job, err := a.BeginTrinoSummaryScopeJob(ctx, s.ID, "control")
			if err != nil {
				t.Fatal(err)
			}
			j, err := trino.ClaimSummaryJob(ctx, a.control, a.namespace, job.ID, job.Binding, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			upstream, _ := url.Parse(endpoint)
			proxy := httputil.NewSingleHostReverseProxy(upstream)
			direct := proxy.Director
			proxy.Director = func(r *http.Request) {
				direct(r)
				// The pinned local coordinator intentionally rejects forwarded
				// identity headers. This test shim is transport-only.
				r.Header["X-Forwarded-For"] = nil
				r.Header.Set("Accept-Encoding", "identity")
				r.Host = upstream.Host
			}
			proxy.ErrorLog = log.New(io.Discard, "", 0)
			arrived, resume := make(chan struct{}), make(chan struct{})
			var posts, gets atomic.Int32
			var proxyURL string
			proxy.ModifyResponse = func(resp *http.Response) error {
				if (resp.Request.Method != "POST" && resp.Request.Method != "GET") || !strings.HasPrefix(resp.Request.URL.Path, "/v1/statement") {
					return nil
				}
				b, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
				resp.Body.Close()
				if err != nil {
					return err
				}
				var page map[string]any
				if err = json.Unmarshal(b, &page); err != nil {
					return err
				}
				if resp.Request.Method == "POST" && (mode == "paused_after_post" || mode == "lost_post_reply") {
					close(arrived)
					select {
					case <-resume:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if mode == "lost_post_reply" {
					return errors.New("injected lost registration response")
				}
				if next, ok := page["nextUri"].(string); ok {
					u, err := url.Parse(next)
					if err != nil {
						return err
					}
					origin, _ := url.Parse(proxyURL)
					u.Scheme, u.Host = origin.Scheme, origin.Host
					page["nextUri"] = u.String()
				}
				b, err = json.Marshal(page)
				resp.Body = io.NopCloser(strings.NewReader(string(b)))
				resp.ContentLength = int64(len(b))
				resp.Header.Del("Content-Length")
				return err
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "POST" {
					posts.Add(1)
					if mode == "paused_before_post" {
						close(arrived)
						select {
						case <-resume:
						case <-ctx.Done():
							return
						}
					}
				}
				if r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/v1/statement/") {
					gets.Add(1)
				}
				proxy.ServeHTTP(w, r)
			}))
			defer server.Close()
			proxyURL = server.URL
			client, err := trino.NewQueuedClient(ctx, proxyURL)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() {
				_, err := trino.StageSummaryScope(ctx, client, j, job.Input, job.Table, func(context.Context, trino.TableName, string) (trino.Result, error) {
					// Successful dispatch is enough for this test. The retained
					// unknown result must then be resolved by native terminal proof.
					return trino.Result{}, ErrUnknown
				})
				done <- err
			}()
			if mode != "success" {
				select {
				case <-arrived:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
					close(resume)
					t.Fatal(err)
				}
				state := drainTrinoRetirement(t, ctx, a, s.ID, nil)
				if state.Admission.Cleaned != 1 {
					close(resume)
					t.Fatal(state)
				}
				close(resume)
			}
			select {
			case err = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if err == nil {
				t.Fatal("missing injected fault")
			}
			var queryID string
			var guarded bool
			if err = a.control.QueryRowContext(ctx, `SELECT query_id,queued_registration FROM lake_admission.trino_summary_operations WHERE namespace=$1 AND job=$2`, a.namespace, job.ID).Scan(&queryID, &guarded); err != nil || !guarded {
				t.Fatal(queryID, guarded, err)
			}
			if mode == "success" {
				if queryID == "" || gets.Load() == 0 {
					t.Fatal("no dispatch", queryID, gets.Load())
				}
				if _, err = a.BeginTrinoSummaryRetirement(ctx, s.ID); err != nil {
					t.Fatal(err)
				}
				drainTrinoRetirement(t, ctx, a, s.ID, base.Terminal)
			} else if queryID != "" || gets.Load() != 0 {
				t.Fatal("retired registration dispatched", queryID, gets.Load())
			}
			r, err := base.Query(ctx, "SHOW TABLES FROM lake."+a.namespace)
			want := 0
			if mode == "success" {
				want = 1
			}
			if err != nil || len(r.Rows) != want || posts.Load() != 1 {
				t.Fatal("unexpected output or submission replay", r, posts.Load(), err)
			}
			t.Logf("mode=%s posts=%d continuation_gets=%d output_tables=%d source_holds_released=1 fixture=%s", mode, posts.Load(), gets.Load(), len(r.Rows), a.namespace)
		})
	}
}
