package trino

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSummaryRecoveryChecksCatalogEvidence(t *testing.T) {
	_, stage := summaryFixture()
	for _, name := range []string{"valid", "owner", "schema", "duplicate_field", "snapshot", "extra_snapshot", "rows", "format", "missing", "oversized"} {
		t.Run(name, func(t *testing.T) {
			fields := []any{}
			for _, field := range strings.Split(valueKeys, ",") {
				fields = append(fields, map[string]any{"name": field, "type": "string"})
			}
			for _, field := range []string{"memberships", "occurrences"} {
				fields = append(fields, map[string]any{"name": field, "type": "long"})
			}
			fields = append(fields, map[string]any{"name": "known_noise", "type": "boolean"})
			properties := map[string]string{"comment": "owned"}
			summary := map[string]string{"total-records": "9007199254740993"}
			snapshot := map[string]any{"snapshot-id": int64(9007199254740993), "summary": summary}
			metadata := map[string]any{"table-uuid": "00000000-0000-0000-0000-000000000001", "format-version": 2, "current-snapshot-id": int64(9007199254740993), "current-schema-id": 0, "properties": properties, "schemas": []any{map[string]any{"schema-id": 0, "fields": fields}}, "snapshots": []any{snapshot}}
			switch name {
			case "owner":
				properties["comment"] = "someone-else"
			case "schema":
				fields[0].(map[string]any)["type"] = "long"
			case "duplicate_field":
				fields[1].(map[string]any)["name"] = "tenant"
			case "snapshot":
				snapshot["snapshot-id"] = int64(1)
			case "extra_snapshot":
				metadata["snapshots"] = []any{snapshot, snapshot}
			case "rows":
				summary["total-records"] = "1.5"
			case "format":
				metadata["format-version"] = 1
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/namespaces/fixture/tables/vals" {
					t.Error(r.URL.Path)
				}
				if name == "missing" {
					w.WriteHeader(404)
					return
				}
				if name == "oversized" {
					_, _ = w.Write([]byte(strings.Repeat(" ", (8<<20)+1)))
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"metadata": metadata})
			}))
			defer server.Close()
			recover, err := RESTSummaryRecovery(server.Client(), server.URL+"/namespaces/fixture/tables", stage)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			result, err := recover(ctx, stage.Values, "owned")
			if name == "valid" {
				if err != nil || result.CatalogCommit == nil || result.CatalogCommit.SnapshotID != 9007199254740993 || result.UpdateCount == nil || *result.UpdateCount != 9007199254740993 {
					t.Fatal(result, err)
				}
			} else if err == nil {
				t.Fatal("unproven output adopted", name)
			}
		})
	}
	if _, err := RESTSummaryRecovery(http.DefaultClient, "http://localhost/namespaces/other/tables", stage); err == nil {
		t.Fatal("wrong namespace accepted")
	}
}
