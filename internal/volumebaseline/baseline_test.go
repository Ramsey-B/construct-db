package volumebaseline

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"jsonstorage/internal/volumeworld"
)

func TestRunDrivesPublicProtocolAndCoversCollections(t *testing.T) {
	c, err := volumeworld.Profile("tiny")
	if err != nil {
		t.Fatal(err)
	}
	c.Sources = []string{"entra_users", "intune_devices", "intune_detected_apps"}
	c.ChangeSteps = 0
	c.ShardRecords = 8
	dataset, err := volumeworld.Generate(t.Context(), c, volumeworld.RunOptions{Root: t.TempDir(), Workers: 2})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	issued := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			http.Error(w, "unauthorized", 401)
			return
		}
		key := strings.TrimSuffix(r.URL.Path, "/operations")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/schema"):
			_, _ = w.Write([]byte(`{"state":"ready","generation":1,"records_seen":1,"records_profiled":1,"coverage_complete":true}`))
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/operations"):
			mu.Lock()
			issued[key] = "op-" + strings.ReplaceAll(key, "/", "-")
			op := issued[key]
			mu.Unlock()
			w.WriteHeader(201)
			_ = json.NewEncoder(w).Encode(map[string]string{"operation_id": op})
		case r.Method == http.MethodPut:
			mu.Lock()
			op := issued[r.URL.Path]
			mu.Unlock()
			if op == "" || r.Header.Get("Idempotency-Key") != op {
				http.Error(w, fmt.Sprintf("bad token want=%q got=%q path=%q", op, r.Header.Get("Idempotency-Key"), r.URL.Path), 400)
				return
			}
			w.WriteHeader(202)
			_, _ = w.Write([]byte(`{"operation_id":"` + op + `","revision":1,"published":false,"expires_at":"2030-01-01T00:00:00Z"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/operations/"):
			_, _ = w.Write([]byte(`{"operation_id":"op","revision":1,"published":true,"expires_at":"2030-01-01T00:00:00Z"}`))
		default:
			http.Error(w, "unexpected", 404)
		}
	}))
	defer server.Close()

	result, err := Run(t.Context(), Config{Dataset: dataset.Directory, BaseURL: server.URL, Token: "test-token", Prefix: "v0_", Workers: 2, Records: 20, WaitPublished: true, WaitSchema: true})
	if err != nil {
		t.Fatal(err)
	}
	if result.AdmittedRecords != 20 || result.PublishedRecords != 20 || result.IssueRequests != 20 || result.WriteRequests != 20 {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(result.Collections) != 3 || result.LogicalBytes == 0 || result.DatasetDigest != dataset.Manifest.ConfigDigest {
		t.Fatalf("baseline omitted corpus evidence: %+v", result)
	}
	if result.SchemaRequests != 3 || len(result.Schemas) != 3 || result.AllReadySchemasMS == 0 || result.ProjectedPublicationHours <= 0 || result.HTTPRequestsPerRecord <= 3 {
		t.Fatalf("baseline omitted readiness or projection evidence: %+v", result)
	}
}

func TestSourceReaderRejectsEscapingManifestPath(t *testing.T) {
	err := volumeworld.ReadEnvelopes(t.Context(), filepath.Join(t.TempDir(), "dataset"), volumeworld.FileEntry{Path: "../outside"}, func(volumeworld.Envelope) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "escapes") {
		t.Fatalf("got %v", err)
	}
}

func TestSourceQuotasAreExactRepresentativeAndWeighted(t *testing.T) {
	files := []volumeworld.FileEntry{
		{Kind: "source", Source: "small", Records: 10},
		{Kind: "source", Source: "large", Records: 90},
	}
	got := sourceQuotas(files, 20)
	if got["small"] < 1 || got["large"] <= got["small"] || got["small"]+got["large"] != 20 {
		t.Fatalf("unexpected quotas: %#v", got)
	}
	got = sourceQuotas(files, 2)
	if got["small"] != 1 || got["large"] != 1 {
		t.Fatalf("minimum representation lost: %#v", got)
	}
}
