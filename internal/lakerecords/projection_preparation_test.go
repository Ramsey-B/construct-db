package lakerecords

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"jsonstorage/internal/jsonprofile"
	"jsonstorage/internal/schemacatalog"
)

func TestSparkPreparationBusyRetainsBackoff(t *testing.T) {
	for _, status := range []int{429, 503, 400, 401} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
		}))
		s, err := (&Store{}).WithSparkPreparation(srv.URL, "private-projection-test-token")
		if err != nil {
			t.Fatal(err)
		}
		results, err := s.projectionPreparation.run(context.Background(), []json.RawMessage{json.RawMessage("{}")}, t.TempDir())
		srv.Close()
		if len(results) != 0 || err == nil || errors.Is(err, errPreparationUnavailable) != (status == 429 || status == 503) || projectionContinuation(err) {
			t.Fatal(status, err)
		}
	}
}

func TestSparkPreparationRejectsUnboundResponse(t *testing.T) {
	const token = "private-projection-test-token"
	task := json.RawMessage(`{"value":"\u2028 \\"}`)
	for _, corruption := range []string{"", "task", "data", "truncated", "trailing"} {
		t.Run(corruption, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var raw []string
				if r.URL.Path != "/prepare" || r.Header.Get("Authorization") != "Bearer "+token ||
					json.NewDecoder(r.Body).Decode(&raw) != nil || len(raw) != 1 || raw[0] != string(task) {
					http.Error(w, "invalid test task", http.StatusBadRequest)
					return
				}
				data := []byte("candidate")
				result := projectionPreparationResult{
					Task: projectionBytesDigest(task), Bytes: int64(len(data)), Digest: projectionBytesDigest(data),
				}
				switch corruption {
				case "task":
					result.Task = projectionBytesDigest([]byte("older cut"))
				case "data":
					data[0] ^= 1
				case "truncated":
					data = data[:len(data)-1]
				}
				_ = writeProjectionPreparation(w, result, bytes.NewReader(data))
				if corruption == "trailing" {
					_, _ = w.Write([]byte("{}"))
				}
			}))
			defer srv.Close()
			store, err := (&Store{}).WithSparkPreparation(srv.URL, token)
			if err != nil {
				t.Fatal(err)
			}
			got, err := store.projectionPreparation.run(context.Background(), []json.RawMessage{task}, t.TempDir())
			if corruption == "" {
				if err != nil || len(got) != 1 {
					t.Fatalf("exact response refused: %v", err)
				}
				if data, err := os.ReadFile(got[0].path); err != nil || string(data) != "candidate" {
					t.Fatalf("unexpected staged Parquet: %q %v", data, err)
				}
			} else if !errors.Is(err, ErrEvidence) || len(got) != 0 {
				t.Fatalf("damaged result escaped the publisher guard: %v", err)
			}
		})
	}
}

func TestProjectionPreparationTaskRequiresScopedDeleteVersion(t *testing.T) {
	c := jsonprofile.Collection{TenantID: "t", CollectionID: "c"}
	snapshot := TableSnapshot{TableUUID: "f2211b84-1a4b-427a-929d-dfa10b5ff836", MetadataLocation: "s3://bucket/warehouse/table/metadata/v1.metadata.json", SnapshotID: 7}
	unit := schemaFile{Path: "s3://bucket/warehouse/table/data/input.parquet", Records: 10, Deletes: []string{"s3://bucket/warehouse/table/data/delete.parquet"}}
	unit.Unit = schemacatalog.SourceUnit{
		ID: unit.unitID(), Version: sourceUnitWithDelete(nativeUnitSeed(snapshot, unit), unit.Deletes[0]), MaxRecords: 10,
	}
	task := projectionPreparationTask{Snapshot: snapshot, Collection: c, Unit: unit,
		Layout: []scalarProjection{{Alias: "p_0001", Type: "integer", Path: []string{"number"}}}}
	if err := task.validate("bucket"); err != nil {
		t.Fatal(err)
	}
	for _, changed := range []string{"s3://other/warehouse/table/data/delete.parquet", "s3://bucket/warehouse/table/data/new-delete.parquet"} {
		task.Unit.Deletes = []string{changed}
		if !errors.Is(task.validate("bucket"), ErrEvidence) {
			t.Fatalf("foreign or stale delete admitted: %s", changed)
		}
	}
}
