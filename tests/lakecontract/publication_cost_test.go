package lakecontract

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/lakerecords"
)

// Finite diagnostic, not another load gate: recover four retained batches, then
// compare 1/16/128 distinct-ID replacements on an equally populated new collection.
// The latter uses its own admission namespace and never bypasses the writer.
// All data/history and the remaining failed-load queue are retained.
func TestLakePublicationCost(t *testing.T) {
	warehouse := os.Getenv("LAKE_PUBLICATION_RETAINED")
	if os.Getenv("LAKE_INTEGRATION") != "1" || warehouse == "" {
		t.Skip("explicit retained synthetic warehouse required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	var requests, downloads, uploads atomic.Int64
	target, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(target)
	direct := proxy.Director
	proxy.Director = func(r *http.Request) {
		direct(r)
		requests.Add(1)
		if r.Body != nil {
			r.Body = &meteredBucketBody{ReadCloser: r.Body, all: &uploads}
		}
	}
	proxy.ModifyResponse = func(r *http.Response) error {
		r.Body = &meteredBucketBody{ReadCloser: r.Body, all: &downloads}
		return nil
	}
	server := httptest.NewServer(proxy)
	defer server.Close()
	s, err := lakerecords.New(recordOpenerEndpoints(warehouse, "http://catalog:8181/catalog", strings.TrimPrefix(server.URL, "http://")), "lake", "generic")
	if err != nil {
		t.Fatal(err)
	}
	s, err = s.WithScalarProjections(16)
	if err != nil {
		t.Fatal(err)
	}
	control := queueControl(t)
	a, err := lakerecords.NewAdmission(control, s, warehouse)
	if err != nil {
		t.Fatal(err)
	}
	counts := func(label string) {
		var pending, complete int
		if e := control.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE NOT complete),count(*) FILTER(WHERE complete) FROM lake_admission.receipts WHERE namespace=$1`, warehouse).Scan(&pending, &complete); e != nil {
			t.Fatal(e)
		}
		t.Logf("retained=%s warehouse=%s pending=%d complete=%d", label, warehouse, pending, complete)
	}
	counts("before")
	defer counts("after")
	type counters struct{ requests, downloads, uploads int64 }
	snapshot := func() counters { return counters{requests.Load(), downloads.Load(), uploads.Load()} }
	measure := func(label string, admission *lakerecords.Admission) {
		starts := map[string]counters{}
		traceCtx := lakerecords.WithPublicationObserver(ctx, func(e lakerecords.PublicationEvent) {
			if e.Started {
				starts[e.Phase] = snapshot()
				return
			}
			old, now := starts[e.Phase], snapshot()
			b, _ := json.Marshal(map[string]any{"case": label, "phase": e.Phase, "records": e.Records, "ms": float64(e.Elapsed) / float64(time.Millisecond), "bucket_requests": now.requests - old.requests, "download_bytes": now.downloads - old.downloads, "upload_bytes": now.uploads - old.uploads})
			t.Logf("publication_cost %s", b)
		})
		start := time.Now()
		ok, e := admission.Step(traceCtx)
		if !ok || e != nil {
			t.Fatalf("%s: worked=%v err=%v", label, ok, e)
		}
		t.Logf("publication_total case=%s ms=%.3f", label, float64(time.Since(start))/float64(time.Millisecond))
	}
	for i := 0; i < 4; i++ {
		measure(fmt.Sprintf("retained-%d", i), a)
	}
	namespace := fmt.Sprintf("publication_cost_%d", time.Now().UnixNano())
	c := jsonprofile.Collection{TenantID: namespace, CollectionID: "populated"}
	t.Logf("diagnostic namespace=%s warehouse=%s", namespace, warehouse)
	if err = s.EnsureCollection(ctx, c); err != nil {
		t.Fatal(err)
	}
	a, err = lakerecords.NewAdmission(control, s, namespace)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Init(ctx); err != nil {
		t.Fatal(err)
	}
	for start := 0; start < 1000; start += 128 {
		var writes []lakerecords.Write
		for i := start; i < start+128 && i < 1000; i++ {
			writes = append(writes, newQueueWrite(t, a, c, workloadID(c.TenantID, c.CollectionID, i), workloadRaw(i, 0)))
		}
		publishQueue(t, a, writes...)
	}
	for _, n := range []int{1, 16, 128} {
		var writes []lakerecords.Write
		for i := 0; i < n; i++ {
			writes = append(writes, newQueueWrite(t, a, c, workloadID(c.TenantID, c.CollectionID, i), workloadRaw(i, n)))
		}
		if _, err = a.Submit(ctx, writes); err != nil {
			t.Fatal(err)
		}
		measure(fmt.Sprintf("distinct-%d", n), a)
		for _, w := range writes {
			r, e := a.Receipt(ctx, w.Key, w.OperationID)
			if e != nil || !r.Complete {
				t.Fatalf("completion: %+v %v", r, e)
			}
			head, e := s.Get(ctx, w.Key)
			if e != nil || string(head.Raw) != string(w.Raw) || head.Revision != r.PayloadRevision {
				t.Fatalf("independent exact head mismatch: %v", e)
			}
		}
	}
}
