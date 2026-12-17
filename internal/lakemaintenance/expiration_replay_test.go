package lakemaintenance

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

// Start a fresh executor at each possible lost-response boundary. The REST
// fixture has already applied the first commit. Only the property restore
// may still be needed. No filesystem or S3 credentials are involved.
func TestMetadataRotationLostResponses(t *testing.T) {
	const dir = "s3://fixture/t/metadata/"
	base, trimmed, final := dir+"base.metadata.json", dir+"trim.metadata.json", dir+"final.metadata.json"
	suffix := []string{dir + "a.metadata.json", dir + "b.metadata.json", base}
	r := ExpirationRequest{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: base, SnapshotID: 2, Digest: strings.Repeat("a", 64), Expire: []int64{1}, Retain: []int64{2}, Rotation: &metadataRotation{3, historyDigest([]string{dir + "x.metadata.json", dir + "y.metadata.json"}), historyDigest(suffix)}}
	marker, _ := json.Marshal(r)
	for _, mode := range []string{"trimmed", "restored", "wrong-log"} {
		t.Run(mode, func(t *testing.T) {
			var restores atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				enc := json.NewEncoder(w)
				if strings.HasSuffix(req.URL.Path, "/config") {
					_ = enc.Encode(map[string]any{"defaults": map[string]string{}, "overrides": map[string]string{}})
					return
				}
				if req.Method == http.MethodPost {
					var body struct {
						Updates []struct {
							Action   string
							Removals []string
						}
					}
					if json.NewDecoder(req.Body).Decode(&body) != nil || len(body.Updates) != 1 || body.Updates[0].Action != "remove-properties" || len(body.Updates[0].Removals) != 1 || body.Updates[0].Removals[0] != historyLimit {
						t.Error("unexpected replay commit")
					}
					restores.Add(1)
				}
				location := trimmed
				properties := map[string]string{expirationProperty: string(marker)}
				files := append([]string{}, suffix...)
				if mode == "wrong-log" {
					files[0] = dir + "x.metadata.json"
				}
				if mode == "restored" || restores.Load() > 0 {
					location = final
					files = append(files, trimmed)
				} else {
					properties[historyLimit] = "3"
				}
				var log []map[string]any
				for i, file := range files {
					log = append(log, map[string]any{"timestamp-ms": 1000 + i, "metadata-file": file})
				}
				meta := map[string]any{
					"format-version": 2, "table-uuid": r.TableUUID, "location": "s3://fixture/t", "last-sequence-number": 2, "last-updated-ms": 2000, "last-column-id": 1,
					"schemas": []any{map[string]any{"type": "struct", "schema-id": 0, "fields": []any{map[string]any{"id": 1, "name": "id", "type": "long", "required": true}}}}, "current-schema-id": 0,
					"partition-specs": []any{map[string]any{"spec-id": 0, "fields": []any{}}}, "default-spec-id": 0, "last-partition-id": 999,
					"sort-orders": []any{map[string]any{"order-id": 0, "fields": []any{}}}, "default-sort-order-id": 0,
					"properties": properties, "metadata-log": log, "current-snapshot-id": 2,
					"snapshots": []any{map[string]any{"snapshot-id": 2, "sequence-number": 2, "timestamp-ms": 1000, "manifest-list": dir + "list.avro", "summary": map[string]string{"operation": "append"}}},
					"refs":      map[string]any{"main": map[string]any{"type": "branch", "snapshot-id": 2}},
				}
				_ = enc.Encode(map[string]any{"metadata-location": location, "metadata": meta})
			}))
			defer server.Close()
			result, err := ExpireMetadata(t.Context(), Config{Catalog: server.URL, Warehouse: "fixture", Namespace: "n", Table: "t"}, r)
			if mode == "wrong-log" {
				if err == nil || restores.Load() != 0 {
					t.Fatal("changed retained log accepted")
				}
				return
			}
			if err != nil || !result.Replayed || result.MetadataLocation != final || (mode == "trimmed" && restores.Load() != 1) || (mode == "restored" && restores.Load() != 0) {
				t.Fatal(result, err, restores.Load())
			}
		})
	}
}
