package collectionhost

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/jsonprofile"
)

// Resolve the answer's content identity through the native catalog and inspect
// only the mutation IDs. Run outside the measured window in a separate reader.
func TestLargeMutationCutOracle(t *testing.T) {
	if os.Getenv("LARGE_MUTATION_CUT_ORACLE") != "1" {
		t.Skip("explicit local mutation-cut oracle")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	c, err := FromEnv(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(c.Tenant, "large_mutation_") || (c.Warehouse != c.Tenant && c.Warehouse != "trino_application") ||
		c.S3Endpoint != "http://objects:9000" || c.CatalogURL != "http://catalog:8181" || c.Bucket != "trino-application" {
		t.Fatal("expected the local synthetic mutation fixture")
	}
	var request struct {
		Sources, IDs []string
	}
	wire, err := io.ReadAll(io.LimitReader(os.Stdin, (32<<10)+1))
	if err != nil || len(wire) > 32<<10 || json.Unmarshal(wire, &request) != nil ||
		len(request.Sources) < 1 || len(request.Sources) > 8 || len(request.IDs) < 1 || len(request.IDs) > 12 {
		t.Fatal("invalid mutation oracle input")
	}
	collection := jsonprofile.Collection{TenantID: c.Tenant, CollectionID: "assets"}
	ids := make(map[string]bool, len(request.IDs))
	for _, id := range request.IDs {
		if _, err = (jsonprofile.RecordKey{Collection: collection, RecordID: id}).Encoding(); err != nil || ids[id] {
			t.Fatal("invalid or repeated mutation record ID")
		}
		ids[id] = true
	}
	tables, err := c.catalogTablesURL(ctx, "generic")
	if err != nil {
		t.Fatal(err)
	}
	alias, _ := json.Marshal([]string{c.Tenant, "assets"})
	tableHash := sha256.Sum256(alias)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, tables+"/c_"+hex.EncodeToString(tableHash[:28]), nil)
	if err != nil {
		t.Fatal(err)
	}
	httpClient := &http.Client{Timeout: 10 * time.Second}
	resp, err := httpClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	wire, err = io.ReadAll(io.LimitReader(resp.Body, (8<<20)+1))
	resp.Body.Close()
	var native struct {
		Location string `json:"metadata-location"`
		Metadata struct {
			UUID      string `json:"table-uuid"`
			Snapshots []struct {
				ID int64 `json:"snapshot-id"`
			} `json:"snapshots"`
		} `json:"metadata"`
	}
	if err != nil || resp.StatusCode != http.StatusOK || len(wire) > 8<<20 || json.Unmarshal(wire, &native) != nil ||
		!strings.HasPrefix(native.Location, "s3://trino-application/") || len(native.Metadata.UUID) != 36 {
		t.Fatal("invalid native catalog metadata", resp.StatusCode, err)
	}
	snapshots := make(map[string]int64, len(native.Metadata.Snapshots))
	for _, snapshot := range native.Metadata.Snapshots {
		content, _ := json.Marshal(struct {
			Collection jsonprofile.Collection
			Version    string
			TableUUID  string
			SnapshotID int64
		}{collection, "iceberg-schema-source-v3", native.Metadata.UUID, snapshot.ID})
		digest := sha256.Sum256(content)
		snapshots[hex.EncodeToString(digest[:])] = snapshot.ID
	}
	db, err := c.queryOpener()(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	type record struct {
		ID, OperationID, Digest string
		Revision                int64
		Deleted                 bool
	}
	result := make(map[string][]record, len(request.Sources))
	for _, source := range request.Sources {
		snapshot, ok := snapshots[source]
		if !ok || snapshot < 1 {
			t.Fatalf("content identity %q is absent from the native history", source)
		}
		args := []any{native.Location, snapshot, c.Tenant}
		for _, id := range request.IDs {
			args = append(args, id)
		}
		args = append(args, len(ids)+1)
		rows, err := db.QueryContext(ctx, `SELECT record_id,operation_id,revision,deleted,raw_bytes,content_hash
FROM iceberg_scan(?,snapshot_from_id:=?) WHERE tenant_id=? AND collection_id='assets' AND record_id IN (`+
			strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+`) LIMIT ?`, args...)
		if err != nil {
			t.Fatal("read exact native mutation cut", err)
		}
		defer rows.Close()
		seen := map[string]bool{}
		records := []record{}
		for rows.Next() {
			var r record
			var raw []byte
			if err = rows.Scan(&r.ID, &r.OperationID, &r.Revision, &r.Deleted, &raw, &r.Digest); err != nil {
				t.Fatal(err)
			}
			digest := sha256.Sum256(raw)
			if !ids[r.ID] || seen[r.ID] || r.Revision < 1 || r.OperationID == "" || r.Digest != hex.EncodeToString(digest[:]) {
				t.Fatal("invalid raw evidence for a mutation record")
			}
			seen[r.ID] = true
			records = append(records, r)
		}
		if err = rows.Err(); err != nil {
			t.Fatal(err)
		}
		if err = rows.Close(); err != nil {
			t.Fatal(err)
		}
		result[source] = records
	}
	wire, err = json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("large_mutation_cut_oracle %s", wire)
}
