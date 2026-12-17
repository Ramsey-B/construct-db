package lakecontract

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/lakerecords"
)

func TestLakePublicationSessions(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost_response=%v", lost), func(t *testing.T) {
			warehouse, control, cold, _, c := queueFixture(t)
			endpoint := "http://catalog:8181/catalog"
			var dropped *atomic.Int32
			if lost {
				endpoint, dropped = dropCatalogCommitResponse(t)
			}
			var opens atomic.Int32
			base := recordOpenerAt(warehouse, endpoint)
			s, err := lakerecords.New(func(ctx context.Context) (*sql.DB, error) { opens.Add(1); return base(ctx) }, "lake", "generic")
			if err != nil {
				t.Fatal(err)
			}
			s, err = s.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
			if err != nil {
				t.Fatal(err)
			}
			s, err = s.WithScalarProjections(16)
			if err != nil {
				t.Fatal(err)
			}
			a, err := lakerecords.NewAdmission(control, s, warehouse)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			var transactionHeadReads, independentHeadReads atomic.Int32
			ctx = lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
				if e.Started {
					return
				}
				switch e.Phase {
				case "batch.heads":
					transactionHeadReads.Add(1)
				case "heads.read":
					independentHeadReads.Add(1)
				}
			})
			done := make(chan error, 1)
			go func() { done <- a.Run(ctx, 10*time.Millisecond, func(err error) { t.Logf("retry: %v", err) }) }()
			t.Cleanup(func() { cancel(); <-done })
			payloads := []string{` {"value":1} `, ` {"value":1} `, `{"value":2,"extra":"new"}`, "", "", `{"value":3,"extra":"recreated"}`}
			physical := []int64{1, 1, 2, 3, 3, 4}
			for i, raw := range payloads {
				w := newQueueWrite(t, a, c, "same", raw)
				w.Delete = raw == ""
				start := time.Now()
				if _, err = a.Submit(ctx, []lakerecords.Write{w}); err != nil {
					t.Fatal(err)
				}
				waitReceipt(t, a, w, int64(i+1))
				r, err := a.Receipt(ctx, w.Key, w.OperationID)
				if err != nil || r.PayloadRevision != physical[i] || r.Unchanged != (i == 1 || i == 4) {
					t.Fatalf("receipt %+v %v", r, err)
				}
				h, err := cold.Head(ctx, w.Key)
				if err != nil || h.Revision != physical[i] || h.Deleted != w.Delete || string(h.Raw) != raw {
					t.Fatalf("cold oracle %+v %v", h, err)
				}
				t.Logf("operation=%d publication_and_oracle_ms=%.3f opens=%d", i+1, float64(time.Since(start))/float64(time.Millisecond), opens.Load())
			}
			want := int32(2)
			if lost {
				want = 3
				if dropped.Load() != 1 {
					t.Fatalf("dropped=%d", dropped.Load())
				}
			}
			if opens.Load() != want {
				t.Fatalf("engine reuse/discard: opens=%d want=%d", opens.Load(), want)
			}
			if !lost && (transactionHeadReads.Load() != int32(len(payloads)) || independentHeadReads.Load() != 2) {
				t.Fatalf("head reads: %d on the write transaction, %d independent no-op checks", transactionHeadReads.Load(), independentHeadReads.Load())
			}
			t.Logf("reused independent reader sees committed replacement, schema extension, no-op, deletion and recreation; warehouse=%s", warehouse)
		})
	}
}

func TestLakePublicationSessionFailure(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" {
		t.Skip("isolated Compose only")
	}
	warehouse, control, cold, _, c := queueFixture(t)
	// Fail the reused verifier's next catalog read after the second successful
	// publication. A pending receipt must survive; retry must not rewrite data.
	var commits, blocked atomic.Int32
	var armed atomic.Bool
	endpoint := catalogProxy(t, func(w http.ResponseWriter, r *http.Request) bool {
		if armed.Load() && r.Method == "GET" && strings.Contains(r.URL.Path, "/tables/") && blocked.CompareAndSwap(0, 1) {
			http.Error(w, "injected verification outage", http.StatusServiceUnavailable)
			return false
		}
		return true
	}, func(r *http.Response) error {
		if r.Request.Method == "POST" && strings.HasSuffix(r.Request.URL.Path, "/transactions/commit") && r.StatusCode < 300 {
			if commits.Add(1) == 2 {
				armed.Store(true)
			}
		}
		return nil
	})
	var opens, failures atomic.Int32
	base := recordOpenerAt(warehouse, endpoint)
	s, err := lakerecords.New(func(ctx context.Context) (*sql.DB, error) { opens.Add(1); return base(ctx) }, "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithPublicationSnapshotLoader(lakeQueryLoader(t, warehouse))
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- a.Run(ctx, 10*time.Millisecond, func(err error) { failures.Add(1); t.Logf("expected retry: %v", err) })
	}()
	t.Cleanup(func() { cancel(); <-done })
	for i := 1; i <= 3; i++ {
		w := newQueueWrite(t, a, c, "same", fmt.Sprintf(`{"value":%d}`, i))
		if _, err = a.Submit(ctx, []lakerecords.Write{w}); err != nil {
			t.Fatal(err)
		}
		waitReceipt(t, a, w, int64(i))
		h, err := cold.Get(ctx, w.Key)
		if err != nil || h.Revision != int64(i) || string(h.Raw) != string(w.Raw) {
			t.Fatalf("recovered head: %+v %v", h, err)
		}
	}
	if opens.Load() != 4 || blocked.Load() != 1 || failures.Load() != 1 || commits.Load() != 3 {
		t.Fatalf("opens=%d blocked=%d failures=%d commits=%d", opens.Load(), blocked.Load(), failures.Load(), commits.Load())
	}
	t.Logf("verification outage discards both warm engines, reconciles without an extra commit, then publishes successor; warehouse=%s", warehouse)
}
