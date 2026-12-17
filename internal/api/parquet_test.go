package api

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestParquetQueryHTTP(t *testing.T) {
	s, err := records.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err = s.SetQueryReadMode("parquet"); err != nil {
		t.Fatal(err)
	}
	_, err = s.Write(context.Background(), "t", []records.Input{{RecordID: "r", Data: json.RawMessage(`{"value":1}`)}}, false, "")
	if err != nil {
		t.Fatal(err)
	}
	file, err := s.Flush(context.Background(), records.ExportConfig{Destination: filepath.Join(t.TempDir(), "batches"), MaxRows: 100, MaxBytes: 1000000})
	if err != nil {
		t.Fatal(err)
	}
	handler := New(s)
	call := func(path, body string, status int) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", path, strings.NewReader(body)))
		if w.Code != status {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	p := `{"plan_version":1,"tenant_id":"t","aggregate":{"op":"record_count"}}`
	v := call("/v1/queries/validate", p, 200)
	if v["execution_route"] != "duckdb-parquet-overlay" || v["parquet_files"] != float64(1) || v["overlay_records"] != float64(0) {
		t.Fatal(v)
	}
	bound, _ := json.Marshal(v["plan"])
	out := call("/v1/queries/execute", string(bound), 200)
	if out["count"] != float64(1) {
		t.Fatal(out)
	}
	point := call("/v1/records/get", `{"tenant_id":"t","record_id":"r"}`, 200)
	if point["data"].(map[string]any)["value"] != float64(1) {
		t.Fatal(point)
	}
	path := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(path, path+".test-missing"); err != nil {
		t.Fatal(err)
	}
	out = call("/v1/queries/execute", p, 503)
	if out["error"].(map[string]any)["code"] != "archive_unavailable" {
		t.Fatal(out)
	}
	point = call("/v1/records/get", `{"tenant_id":"t","record_id":"r"}`, 503)
	if point["error"].(map[string]any)["code"] != "archive_unavailable" {
		t.Fatal(point)
	}
	call("/v1/queries/execute", `{"plan_version":1,"tenant_id":"t","files":["/etc/passwd"]}`, 400)
	call("/v1/queries/execute", `{"plan_version":1,"tenant_id":"t","read_mode":"heads"}`, 400)
}

func TestArchiveArrayPreflightHTTP(t *testing.T) {
	s, err := records.OpenWithOptions(context.Background(), "", records.OpenOptions{QueryReadMode: "parquet"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	data, _ := json.Marshal(map[string]any{"items": []string{"a", "b"}, strings.Repeat("z", 3000): true})
	if _, err = s.Write(context.Background(), "t", []records.Input{{RecordID: "r", Data: data}}, false, ""); err != nil {
		t.Fatal(err)
	}
	file, err := s.Flush(context.Background(), records.ExportConfig{Destination: filepath.Join(t.TempDir(), "batches"), MaxRows: 100, MaxBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	cat, err := s.SearchFields(context.Background(), records.CatalogRequest{TenantID: "t"})
	if err != nil {
		t.Fatal(err)
	}
	var array string
	for _, f := range cat.Fields {
		if f.Path == `$["items"]` {
			array = f.FieldID
		}
	}
	body, _ := json.Marshal(records.Plan{PlanVersion: 1, TenantID: "t", Aggregate: &records.Aggregate{Op: "element_count", ArrayFieldID: array}})
	handler := New(s)
	call := func(status int) map[string]any {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("POST", "/v1/queries/validate", strings.NewReader(string(body))))
		if w.Code != status {
			t.Fatal(w.Code, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	v := call(200)
	if v["preflight_parquet_files"] != float64(1) || v["estimated_preflight_bytes"].(float64) <= 0 || v["estimated_array_elements"] != float64(2) {
		t.Fatal(v)
	}
	path := strings.TrimSuffix(file.Manifest, ".manifest.json") + ".parquet"
	if err = os.Rename(path, path+".hidden"); err != nil {
		t.Fatal(err)
	}
	if got := call(503); got["error"].(map[string]any)["code"] != "archive_unavailable" {
		t.Fatal(got)
	}
}
