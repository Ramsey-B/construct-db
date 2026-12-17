package lakecontract

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
	"jsonstorage/internal/queryspec"
)

// This is admission isolation, not throughput: pause actual S3 reads on one
// real serving process, fill its read lane, and exercise durable writes/control.
func TestLakeCollectionAdmissionIsolation(t *testing.T) {
	if os.Getenv("LAKE_INTEGRATION") != "1" || os.Getenv("LAKE_COLLECTION_BINARY") == "" {
		t.Skip("requires isolated stack and serving binary")
	}
	warehouse := bootstrapLake(t)
	_ = queueControl(t)
	background, _ := startCollectionReplica(t, warehouse, "all")
	const col = "admission-records"
	const raw = ` {"id":"one","value":9007199254740993} `
	a := background.write(replicaToken, col, "one", raw, false)
	b := background.write(replicaToken, col, "two", `{"id":"two"}`, false)
	g := background.ready(replicaToken, col, []collectionapi.After{{RecordID: a.id, OperationID: a.op}, {RecordID: b.id, OperationID: b.op}})
	upstream, _ := url.Parse("http://minio:9000")
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var hold atomic.Bool
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hold.Load() && r.Method == "GET" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(bucket.Close)
	api, _ := startCollectionReplicaWithOptions(t, warehouse, "none", replicaOptions{s3Endpoint: bucket.URL, guardDirectory: privateReplicaGuard(t), guardDomain: "isolated"})
	q := collectionapi.Query{Generation: g.Generation, Plan: queryspec.Plan{Collection: col, Mode: "records", Output: "left"}, Limits: queryspec.Limits{Rows: 1, Bytes: 1 << 20}}
	var page collectionapi.RecordPage
	wire := api.expect(replicaToken, col, "POST", "/queries/pages/start", q, "", 200)
	if json.Unmarshal(wire, &page) != nil || page.NextCursor == "" {
		t.Fatal("retained cursor required")
	}
	q.Plan.Mode = "count"
	q.Plan.Version, q.Plan.Output = queryspec.JoinTreeV1, col
	q.Collections = []collectionapi.CollectionVersion{{Collection: col, Generation: g.Generation}}
	q.Generation = 0
	var result collectionapi.Result
	wire = api.expect(replicaToken, col, "POST", "/queries/snapshots/start", q, "", 200)
	if json.Unmarshal(wire, &result) != nil || result.Snapshot == nil {
		t.Fatal("retained snapshot required")
	}
	hold.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	type answer struct {
		code int
		raw  string
		err  error
	}
	answers := make(chan answer, 7)
	var wg sync.WaitGroup
	defer func() { unblock(); cancel(); wg.Wait() }()
	for i := 0; i < 7; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, _ := http.NewRequestWithContext(ctx, "GET", api.server.URL+"/v2/collections/"+col+"/records/one", nil)
			r.Header.Set("Authorization", "Bearer "+replicaToken)
			resp, err := http.DefaultClient.Do(r)
			if err != nil {
				answers <- answer{err: err}
				return
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			answers <- answer{resp.StatusCode, string(body), err}
		}()
	}
	select {
	case got := <-answers:
		if got.err != nil || got.code != 429 {
			t.Fatal("expected saturated query lane", got)
		}
	case <-ctx.Done():
		t.Fatal("query lane never saturated")
	}
	start := time.Now()
	m := api.write(replicaToken, col, "three", `{"id":"three"}`, false)
	api.expect(replicaToken, col, "GET", "/records/three/operations/"+url.PathEscape(m.op), nil, "", 200)
	api.expect(replicaToken, col, "POST", "/schema", map[string]any{}, "", 200)
	api.expect(replicaToken, col, "POST", "/queries/pages/close", map[string]string{"cursor": page.NextCursor}, "", 204)
	api.expect(replicaToken, col, "POST", "/queries/snapshots/close", map[string]string{"token": result.Snapshot.Token}, "", 204)
	if time.Since(start) > 2*time.Second {
		t.Fatal("write/control isolation exceeded 2 seconds")
	}
	unblock()
	for i := 0; i < 6; i++ {
		select {
		case got := <-answers:
			if got.err != nil || got.code != 200 || got.raw != raw {
				t.Fatal("exact recovered raw read", got)
			}
		case <-ctx.Done():
			t.Fatal("held reads did not recover")
		}
	}
	background.ready(replicaToken, col, []collectionapi.After{{RecordID: m.id, OperationID: m.op}})
	t.Logf("warehouse=%s: six held real S3 reads, seventh rejected; write/receipt/schema/page-close/snapshot-close progress; six exact recovered reads; admitted write published", warehouse)
}
