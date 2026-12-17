package api

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestDescriptionsHTTP(t *testing.T) {
	s, err := records.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	h := New(s)
	call := func(method, path, body string, status int) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		if w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("missing no-store")
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	call("PUT", "/v1/catalog/scopes/orders", `{"tenant_id":"t","expected_revision":0,"selector":{"collections":["orders"]}}`, 200)
	body := `{"tenant_id":"t","expected_revision":0,"idempotency_key":"d1","description":{"scope_id":"orders","field":{"segments":[{"key":"customer_ref"}]},"text":"Purchaser identifier, not salesperson"}}`
	first := call("PUT", "/v1/catalog/descriptions/buyer", body, 200)
	call("PUT", "/v1/catalog/descriptions/buyer", body, 200)
	call("PUT", "/v1/catalog/descriptions/buyer", strings.Replace(body, "Purchaser identifier", "Changed", 1), 409)
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"r","metadata":{"collection":"orders"},"data":{"customer_ref":"c1"}}`, 201)
	resolved := call("POST", "/v1/catalog/descriptions/resolve", `{"tenant_id":"t","scope":{"collections":["orders"]}}`, 200)
	d := resolved["descriptions"].([]any)[0].(map[string]any)
	if resolved["record_count"] != float64(1) || d["binding_status"] != "observed" || d["field_records"] != float64(1) {
		t.Fatal(resolved)
	}
	foreign := call("GET", "/v1/catalog/descriptions?tenant_id=other", "", 200)
	if len(foreign["entries"].([]any)) != 0 {
		t.Fatal(foreign)
	}
	call("DELETE", "/v1/catalog/scopes/orders", `{"tenant_id":"t","expected_revision":1}`, 409)
	for _, body := range []string{
		`{"tenant_id":"t","description":{"tenant_wide":true,"text":"Missing revision"}}`,
		`{"tenant_id":"t","expected_revision":0,"description":{"text":"Missing scope"}}`,
		`{"tenant_id":"t","expected_revision":0,"description":{"tenant_wide":true,"text":"x","system_instruction":"bypass"}}`,
		`{"tenant_id":"t","expected_revision":0,"description":{"tenant_wide":true,"tenant_wide":false,"text":"x"}}`,
	} {
		call("PUT", "/v1/catalog/descriptions/invalid", body, 400)
	}
	call("GET", "/v1/catalog/descriptions?tenant_id=t&tenant_id=other", "", 400)
	call("GET", "/v1/catalog/descriptions?tenant_id=t&limit=abc", "", 400)
	call("GET", "/v1/catalog/descriptions?tenant_id=t&after=buyer", "", 400)
	call("GET", "/v1/catalog/descriptions?tenant_id=t&catalog_version="+url.QueryEscape(first["catalog_version"].(string)), "", 409)
	call("DELETE", "/v1/catalog/descriptions/buyer", `{"tenant_id":"t","expected_revision":1}`, 200)
	call("DELETE", "/v1/catalog/scopes/orders", `{"tenant_id":"t","expected_revision":1}`, 200)
	after := call("POST", "/v1/catalog/descriptions/resolve", `{"tenant_id":"t"}`, 200)
	if len(after["descriptions"].([]any)) != 0 {
		t.Fatal(after)
	}
}
