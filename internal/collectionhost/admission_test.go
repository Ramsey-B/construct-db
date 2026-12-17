package collectionhost

import (
	"context"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"jsonstorage/internal/collectionapi"
)

// Exercise the actual API classifier and host middleware over real HTTP, while
// deterministically holding handlers instead of depending on query timing.
type classifiedHandler struct {
	*collectionapi.Server
	handle http.Handler
}

func (h classifiedHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.handle.ServeHTTP(w, r)
}

type unusedAdmissionPorts struct {
	collectionapi.Records
	collectionapi.Catalog
	collectionapi.Executor
}

func TestServeIsolatesQueryWriteAndControlCapacity(t *testing.T) {
	c := envConfig(t, nil)
	p := &unusedAdmissionPorts{}
	api, err := collectionapi.New(p, p, p, c.TenantResolver)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	entered := make(chan struct{}, c.Concurrent)
	release := make(chan struct{})
	done := make(chan error, 1)
	var requests sync.WaitGroup
	h := classifiedHandler{api, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Hold") == "1" {
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(204)
	})}
	go func() { done <- c.Serve(ctx, l, h, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }) }()
	defer func() {
		close(release)
		requests.Wait()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("shutdown stuck")
		}
	}()
	client := &http.Client{Timeout: 4 * time.Second}
	defer client.CloseIdleConnections()
	call := func(method, path string, hold, auth bool) int {
		r, _ := http.NewRequest(method, "http://"+l.Addr().String()+path, nil)
		if auth {
			r.Header.Set("Authorization", "Bearer "+testToken)
		}
		if hold {
			r.Header.Set("Hold", "1")
		}
		resp, err := client.Do(r)
		if err != nil {
			t.Error(err)
			return 0
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}
	start := func(path string) {
		requests.Add(1)
		go func() { defer requests.Done(); call("POST", path, true, true) }()
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("handler not admitted")
		}
	}
	const base = "/v2/collections/c"
	for i := 0; i < c.Concurrent-2; i++ {
		start(base + "/queries/execute")
	}
	if code := call("POST", base+"/queries/execute", false, true); code != 429 {
		t.Fatal("query overflow", code)
	}
	if code := call("POST", base+"/records/r/operations", false, true); code != 204 {
		t.Fatal("write starved", code)
	}
	start(base + "/records/r/operations")
	if code := call("POST", base+"/records/r/operations", false, true); code != 429 {
		t.Fatal("write overflow", code)
	}
	for _, path := range []string{base + "/schema", base + "/queries/pages/close", base + "/queries/snapshots/close"} {
		if code := call("POST", path, false, true); code != 204 {
			t.Fatal("control starved", path, code)
		}
	}
	start(base + "/schema")
	if code := call("POST", base+"/queries/pages/close", false, true); code != 429 {
		t.Fatal("control overflow", code)
	}
	if code := call("POST", base+"/records/r/operations", false, false); code != 401 {
		t.Fatal("auth bypass", code)
	}
	if code := call("GET", "/readyz", false, false); code != 204 {
		t.Fatal("health starved", code)
	}
}
