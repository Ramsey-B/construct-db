package collectionapi

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

type fakePorts struct {
	calls int
	key   jsonprofile.RecordKey
	raw   string
	fail  error
}

func (f *fakePorts) Issue(_ context.Context, k jsonprofile.RecordKey) (string, error) {
	f.calls++
	f.key = k
	return "issued", f.fail
}
func (f *fakePorts) Write(_ context.Context, k jsonprofile.RecordKey, op string, b []byte, d bool) (Receipt, error) {
	f.calls++
	f.key = k
	f.raw = string(b)
	return Receipt{OperationID: op, Revision: 1}, f.fail
}
func (f *fakePorts) Receipt(_ context.Context, k jsonprofile.RecordKey, op string) (Receipt, error) {
	f.calls++
	f.key = k
	return Receipt{OperationID: op, Published: true}, f.fail
}
func (f *fakePorts) Get(_ context.Context, k jsonprofile.RecordKey, op string) (RawRecord, error) {
	f.calls++
	f.key = k
	return RawRecord{Raw: []byte(f.raw), Revision: 2}, f.fail
}
func (f *fakePorts) Schema(_ context.Context, c jsonprofile.Collection, a []After) (Schema, error) {
	f.calls++
	f.key.Collection = c
	return Schema{State: "missing"}, f.fail
}
func (f *fakePorts) Fields(_ context.Context, c jsonprofile.Collection, in FieldSearch) (FieldPage, error) {
	f.calls++
	f.key.Collection = c
	return FieldPage{}, f.fail
}
func (f *fakePorts) Execute(_ context.Context, c jsonprofile.Collection, in Query) (Result, error) {
	f.calls++
	f.key.Collection = c
	return Result{Complete: true}, f.fail
}
func request(s http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	return w
}
func server(t *testing.T, f *fakePorts) *Server {
	t.Helper()
	s, e := New(f, f, f, func(*http.Request) (string, error) { return "authorized-tenant", nil })
	if e != nil {
		t.Fatal(e)
	}
	return s
}

func TestHTTPRejectsAmbiguousAndUnboundedEnvelopes(t *testing.T) {
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"schema", `{"tenant_id":"attacker"}`, 400},
		{"schema", `{"after":[],"after":[]}`, 400},
		{"schema", `{"after":[{"Record_ID":"x","operation_id":"y"}]}`, 400},
		{"schema", `null`, 400},
		{"schema", `{} {}`, 400},
		{"schema", strings.Repeat(" ", 65537), 413},
		{"fields/search", `{"generation":1,"limit":101}`, 400},
		{"fields/search", `{"generation":0,"limit":1}`, 400},
		{"fields/search", `{"generation":1,"limit":1,"type":"made-up"}`, 400},
		{"queries/execute", `{"generation":1,"plan":{"collection":"another","output":"left","mode":"count"},"limits":{"rows":1,"bytes":100}}`, 400},
		{"queries/execute", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"count","sql":"select 1"},"limits":{"rows":1,"bytes":100}}`, 400},
		{"queries/execute", `{"generation":1,"plan":{"collection":"c","output":"left","mode":"count"},"limits":{"Rows":1,"bytes":100}}`, 400},
	} {
		t.Run(tc.path+tc.body[:min(20, len(tc.body))], func(t *testing.T) {
			f := &fakePorts{}
			w := request(server(t, f), "POST", "/v2/collections/c/"+tc.path, tc.body, nil)
			if w.Code != tc.status || f.calls != 0 {
				t.Fatal(w.Code, w.Body.String(), f.calls)
			}
		})
	}
}
func TestHTTPRawIdentityAndTenantBoundary(t *testing.T) {
	f := &fakePorts{}
	s := server(t, f)
	raw := " { \"key\":1,\"key\":2,\"n\":9007199254740993 }\n"
	w := request(s, "PUT", "/v2/collections/a%2Fb/records/id%2Fwith%20space", raw, map[string]string{"Idempotency-Key": "issued", "X-Tenant-ID": "attacker"})
	if w.Code != 202 || f.raw != raw || f.key.TenantID != "authorized-tenant" || f.key.CollectionID != "a/b" || f.key.RecordID != "id/with space" {
		t.Fatal(w.Code, f)
	}
	w = request(s, "GET", "/v2/collections/a%2Fb/records/id%2Fwith%20space", "", nil)
	if w.Code != 200 || w.Body.String() != raw || w.Header().Get("X-Record-Revision") != "2" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w)
	}
	w = request(s, "GET", "/v2/collections/%2E%2E/records/%2E", "", nil)
	if w.Code != 200 || f.key.CollectionID != ".." || f.key.RecordID != "." {
		t.Fatal("escaped dot identity changed", w.Code, f.key)
	}
	for _, tc := range []struct {
		method, body string
		headers      map[string]string
		status       int
	}{
		{"PUT", `{}`, nil, 400}, {"PUT", `{`, map[string]string{"Idempotency-Key": "issued"}, 400},
		{"DELETE", `{}`, map[string]string{"Idempotency-Key": "issued"}, 413},
	} {
		before := f.calls
		w = request(s, tc.method, "/v2/collections/c/records/id", tc.body, tc.headers)
		if w.Code != tc.status || f.calls != before {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	if _, e := New(f, f, f, nil); e == nil {
		t.Fatal("missing tenant resolver accepted")
	}
	denied, _ := New(f, f, f, func(*http.Request) (string, error) { return "", errors.New("private auth detail") })
	before := f.calls
	w = request(denied, "POST", "/v2/collections/c/schema", `{}`, nil)
	if w.Code != 401 || f.calls != before || strings.Contains(w.Body.String(), "private") {
		t.Fatal(w)
	}
}

func TestHTTPLargeRecordBodyBoundary(t *testing.T) {
	f := &fakePorts{}
	s := server(t, f)
	raw := strings.Repeat(" ", jsonprofile.MaxRecordBytes-2) + `{}`
	path := "/v2/collections/c/records/id"
	w := request(s, "PUT", path, raw, map[string]string{"Idempotency-Key": "issued"})
	if w.Code != 202 || f.raw != raw {
		t.Fatal("max-size raw record was not accepted verbatim", w.Code, len(f.raw))
	}
	oversized := httptest.NewRequest("PUT", path, io.MultiReader(strings.NewReader(raw), strings.NewReader(" ")))
	oversized.Header.Set("Idempotency-Key", "issued")
	w = httptest.NewRecorder()
	s.ServeHTTP(w, oversized)
	if w.Code != 413 || f.calls != 1 {
		t.Fatal("oversized chunked body reached storage", w.Code, f.calls)
	}
}
func TestHTTPErrorsNeverLeakStorageDetails(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{ErrNotReady, 409, "schema_not_ready"}, {ErrVisibility, 409, "write_not_visible"}, {ErrConflict, 409, "conflict"}, {ErrCapacity, 429, "capacity_exhausted"}, {ErrExpired, 410, "operation_expired"}, {ErrUnsupported, 422, "unsupported_query"}, {errors.New("s3://private/key password=secret"), 503, "unavailable"},
	} {
		f := &fakePorts{fail: tc.err}
		w := request(server(t, f), "POST", "/v2/collections/c/schema", `{}`, nil)
		if w.Code != tc.status || w.Body.String() != `{"error":"`+tc.code+`"}` {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
