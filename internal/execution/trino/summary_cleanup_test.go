package trino

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSummaryOutputPurgeOwnership(t *testing.T) {
	for _, mode := range []string{"valid", "lost_reply", "foreign_owner", "replacement_uuid", "wrong_schema", "absent", "proxy_404", "unauthorized", "wrong_namespace", "unknown_kind"} {
		t.Run(mode, func(t *testing.T) {
			out := SummaryOwnedOutput{Table: TableName{Catalog: "lake", Schema: "fixture", Table: "values"}, Kind: "values", Marker: SummaryOwnerMarker("job", "binding", 2)}
			id := "00000000-0000-0000-0000-000000000001"
			fields := []any{}
			for name, typ := range summaryOutputSchema(1) {
				fields = append(fields, map[string]any{"name": name, "type": typ})
			}
			metadata := map[string]any{"table-uuid": id, "format-version": 2, "current-snapshot-id": int64(2), "current-schema-id": 0, "properties": map[string]string{"comment": out.Marker}, "schemas": []any{map[string]any{"schema-id": 0, "fields": fields}}, "snapshots": []any{map[string]any{"snapshot-id": 1, "summary": map[string]string{"total-records": "0"}}, map[string]any{"snapshot-id": 2, "summary": map[string]string{"total-records": "1"}}}}
			switch mode {
			case "foreign_owner":
				metadata["properties"] = map[string]string{"comment": "foreign"}
			case "replacement_uuid":
				metadata["table-uuid"] = "00000000-0000-0000-0000-000000000002"
			case "wrong_schema":
				fields[0].(map[string]any)["type"] = "float"
			case "wrong_namespace":
				out.Table.Schema = "other"
			case "unknown_kind":
				out.Kind = "arbitrary"
			}
			absent, deletes := mode == "absent", 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/namespaces/fixture/tables/values" {
					t.Error("unexpected target", r.URL.Path)
				}
				if mode == "proxy_404" {
					w.WriteHeader(404)
					return
				}
				if mode == "unauthorized" {
					w.WriteHeader(403)
					return
				}
				if absent {
					w.WriteHeader(404)
					_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"type": "NoSuchTableException"}})
					return
				}
				if r.Method == http.MethodDelete {
					deletes++
					absent = true
					if r.URL.Query().Get("purgeRequested") != "true" {
						t.Error("purge not requested")
					}
					if mode == "lost_reply" {
						w.WriteHeader(500)
					} else {
						w.WriteHeader(204)
					}
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"metadata": metadata})
			}))
			defer server.Close()
			catalog, err := RESTSummaryOutputCatalog(server.Client(), server.URL+"/namespaces/fixture/tables")
			if err != nil {
				t.Fatal(err)
			}
			err = catalog.Purge(context.Background(), out, id)
			if mode == "valid" || mode == "absent" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("unverified deletion accepted")
			}
			if mode == "lost_reply" {
				if !errors.Is(err, ErrSummaryUnknown) {
					t.Fatal(err)
				}
				if err = catalog.Purge(context.Background(), out, id); err != nil {
					t.Fatal("lost reply not recovered", err)
				}
			}
			want := 0
			if mode == "valid" || mode == "lost_reply" {
				want = 1
			}
			if deletes != want {
				t.Fatal("unexpected destructive calls", deletes, want)
			}
		})
	}
}
