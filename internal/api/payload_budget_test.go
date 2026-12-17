package api

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestHTTPPayloadBackpressure(t *testing.T) {
	s, err := records.OpenWithOptions(context.Background(), "", records.OpenOptions{MaxResidentPayloadBytes: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := New(s)
	call := func(path, body string, code int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		h.ServeHTTP(w, r)
		if w.Code != code {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
		return w
	}
	body := `{"tenant_id":"t","records":[{"record_id":"r","data":{}}],"idempotency_key":"one"}`
	call("/v1/records/batch", body, 200)
	w := call("/v1/records/batch", `{"tenant_id":"t","records":[{"record_id":"new","data":0}]}`, 429)
	if w.Header().Get("Retry-After") != "5" || !strings.Contains(w.Body.String(), `"code":"storage_backpressure"`) || !strings.Contains(w.Body.String(), `"index":0`) {
		t.Fatal(w.Header(), w.Body.String())
	}
	call("/v1/records/batch", body, 200)
	call("/v1/records/delete", `{"tenant_id":"t","record_id":"r"}`, 200)
	call("/v1/records/get", `{"tenant_id":"t","record_id":"r"}`, 404)
}
