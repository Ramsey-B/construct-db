package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestHTTPContract(t *testing.T) {
	s, err := records.Open(filepath.Join(t.TempDir(), "api.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	server := httptest.NewServer(New(s))
	defer server.Close()
	call := func(method, path, body string, status int) map[string]any {
		t.Helper()
		req, _ := http.NewRequest(method, server.URL+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != status {
			t.Fatalf("%s %s: %d %s; want %d", method, path, resp.StatusCode, b, status)
		}
		var result map[string]any
		if err = json.Unmarshal(b, &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	call("GET", "/readyz", "", 200)
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"a/b c","data":{"old":true}}`, 201)
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"a/b c","data":{"new":true},"expected_revision":1}`, 200)
	got := call("POST", "/v1/records/get", `{"tenant_id":"t","record_id":"a/b c"}`, 200)
	data := got["data"].(map[string]any)
	if _, ok := data["old"]; ok || data["new"] != true {
		t.Fatalf("replacement merged: %v", data)
	}
	call("PUT", "/v1/records", `{"tenant_id":"t","record_id":"a/b c","data":null,"expected_revision":0}`, 409)
	call("POST", "/v1/records/batch", `{"tenant_id":"t","records":[{"record_id":"one","data":[1,2]},{"record_id":"two","data":null}],"idempotency_key":"batch-1"}`, 200)
	call("POST", "/v1/records/delete-batch", `{"tenant_id":"t","records":[{"record_id":"one"},{"record_id":"two"}]}`, 200)
	call("POST", "/v1/records/get", `{"tenant_id":"t","record_id":"one"}`, 404)
	call("POST", "/v1/records/get", `{"tenant_id":"another","record_id":"a/b c"}`, 404)
	call("POST", "/v1/records/delete", `{"tenant_id":"t","record_id":"a/b c"}`, 200)
	call("POST", "/v1/records/get", `{"tenant_id":"t","record_id":"a/b c"}`, 404)
	for _, raw := range []string{
		`{"tenant_id":"t","record_id":"r"}`,
		`{"tenant_id":"t","record_id":"r","data":{},"datta":{}}`,
		`{"tenant_id":"t","tenant_id":"other","record_id":"r","data":{}}`,
		`{"tenant_id":"t","record_id":"r","data":{"x":1,"x":2}}`,
		`{"tenant_id":"t","record_id":"r","data":{}} {}`,
	} {
		call("PUT", "/v1/records", raw, 400)
	}
	call("PUT", "/v1/records", string(bytes.Repeat([]byte(" "), MaxRequestBytes+1)), 413)
	call("GET", "/v1/storage/status", "", 200)
}
