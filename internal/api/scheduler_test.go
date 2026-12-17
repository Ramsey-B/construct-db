package api

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"jsonstorage/internal/records"
)

func TestSchedulerHTTPContract(t *testing.T) {
	s, err := records.Open("")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler := New(s)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/records/get", strings.NewReader(`{"tenant_id":"t","record_id":"r"}`)).WithContext(ctx)
	handler.ServeHTTP(w, req)
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"request_canceled"`) {
		t.Fatalf("cancel mapping: %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	fail(w, &records.Error{Code: "server_busy", Message: "queue full"})
	if w.Code != 429 {
		t.Fatal(w.Code)
	}
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/v1/storage/status", nil))
	var result struct {
		Scheduler records.SchedulerStatus `json:"scheduler"`
	}
	if err = json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 {
		t.Fatalf("status: %s %v", w.Body.String(), err)
	}
	if result.Scheduler.Active != "idle" || result.Scheduler.ForegroundCanceled != 1 {
		t.Fatal(result)
	}
}
