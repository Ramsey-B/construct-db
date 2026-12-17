package lakerecords

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"

	"jsonstorage/internal/jsonprofile"
)

func TestWriteBulkSegmentExactContract(t *testing.T) {
	dir := t.TempDir()
	destination := filepath.Join(dir, "part-00000.parquet")
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	inputs := []BulkInput{
		{RecordID: "a", Revision: 1, OperationID: "import/a", Raw: []byte(` {"id":"a","owners":[{"id":"u-1"}]} `)},
		{RecordID: "b", Revision: 3, OperationID: "import/b", Raw: []byte(`{"id":"b","score":2.50}`)},
		{RecordID: "c", Revision: 4, OperationID: "import/c", Deleted: true},
	}
	segment, err := WriteBulkSegment(context.Background(), destination, collection, sliceBulkSource(inputs), BulkSegmentOptions{BatchRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	if segment.Rows != 3 || segment.RawBytes != int64(len(inputs[0].Raw)+len(inputs[1].Raw)) || segment.ProfileBytes == 0 || segment.FileBytes <= 0 || len(segment.SHA256) != 64 {
		t.Fatalf("unexpected segment: %+v", segment)
	}
	data, err := os.ReadFile(destination)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	if segment.SHA256 != hex.EncodeToString(digest[:]) || segment.FileBytes != int64(len(data)) {
		t.Fatal("segment byte evidence does not bind the completed file")
	}

	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.Query(`SELECT tenant_id,collection_id,record_id,revision,operation_id,deleted,raw_bytes,content_hash,profile_json,projection_complete FROM read_parquet(?) ORDER BY record_id`, destination)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i := 0; rows.Next(); i++ {
		var tenant, col, id, operation, contentHash string
		var revision int64
		var deleted, projected bool
		var raw, profile []byte
		if err = rows.Scan(&tenant, &col, &id, &revision, &operation, &deleted, &raw, &contentHash, &profile, &projected); err != nil {
			t.Fatal(err)
		}
		want := inputs[i]
		h := sha256.Sum256(want.Raw)
		if tenant != collection.TenantID || col != collection.CollectionID || id != want.RecordID || revision != want.Revision || operation != want.OperationID || deleted != want.Deleted || string(raw) != string(want.Raw) || contentHash != hex.EncodeToString(h[:]) || projected {
			t.Fatalf("row %d differs from input: %q %q %q %d %q %v %q %q %v", i, tenant, col, id, revision, operation, deleted, raw, contentHash, projected)
		}
		if want.Deleted {
			if len(profile) != 0 {
				t.Fatal("tombstone retained a profile")
			}
			continue
		}
		var summary recordEvidenceDocument
		if json.Unmarshal(profile, &summary) != nil || summary.Version != RecordEvidenceVersion || summary.Source.Collection != collection || summary.Source.Slice != id || summary.Source.Snapshot != fmt.Sprint(revision) || !summary.Complete {
			t.Fatalf("row %d has invalid profile binding: %s", i, profile)
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestWriteBulkSegmentRejectsUnsafeOrAmbiguousOutput(t *testing.T) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	for name, inputs := range map[string][]BulkInput{
		"duplicate": {
			{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{}`)},
			{RecordID: "a", Revision: 2, OperationID: "two", Raw: []byte(`{}`)},
		},
		"out_of_order": {
			{RecordID: "b", Revision: 1, OperationID: "one", Raw: []byte(`{}`)},
			{RecordID: "a", Revision: 1, OperationID: "two", Raw: []byte(`{}`)},
		},
		"bad_json": {{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{"no":`)}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			destination := filepath.Join(dir, "bad.parquet")
			if _, err := WriteBulkSegment(context.Background(), destination, collection, sliceBulkSource(inputs), BulkSegmentOptions{}); err == nil {
				t.Fatal("unsafe segment succeeded")
			}
			if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("failed segment became visible")
			}
			partials, _ := filepath.Glob(filepath.Join(dir, ".bad.parquet.partial-*"))
			if len(partials) != 0 {
				t.Fatalf("failed segment leaked partial files: %v", partials)
			}
		})
	}

	destination := filepath.Join(t.TempDir(), "existing.parquet")
	if err := os.WriteFile(destination, []byte("owner"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := WriteBulkSegment(context.Background(), destination, collection, sliceBulkSource([]BulkInput{{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{}`)}}), BulkSegmentOptions{}); err == nil {
		t.Fatal("existing destination overwritten")
	}
	data, _ := os.ReadFile(destination)
	if string(data) != "owner" {
		t.Fatal("existing destination changed")
	}
}

func TestWriteBulkSegmentCancellationIsNotPublished(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	destination := filepath.Join(t.TempDir(), "cancelled.parquet")
	source := func(ctx context.Context, yield func(BulkInput) error) error {
		if err := yield(BulkInput{RecordID: "a", Revision: 1, OperationID: "one", Raw: []byte(`{}`)}); err != nil {
			return err
		}
		cancel()
		return yield(BulkInput{RecordID: "b", Revision: 1, OperationID: "two", Raw: []byte(`{}`)})
	}
	_, err := WriteBulkSegment(ctx, destination, jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, source, BulkSegmentOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want cancellation", err)
	}
	if _, err = os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("cancelled segment became visible")
	}
}

func BenchmarkWriteBulkSegment(b *testing.B) {
	collection := jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}
	raw := []byte(`{"id":"device-00000000","owner":{"id":"user-00000000"},"software":[{"name":"Notepad++","version":"8.7.5"}]}`)
	b.ReportAllocs()
	for n := 0; n < b.N; n++ {
		destination := filepath.Join(b.TempDir(), "segment.parquet")
		source := func(ctx context.Context, yield func(BulkInput) error) error {
			for i := 0; i < 10000; i++ {
				if err := yield(BulkInput{RecordID: fmt.Sprintf("record-%08d", i), Revision: 1, OperationID: fmt.Sprintf("import-%08d", i), Raw: raw}); err != nil {
					return err
				}
			}
			return nil
		}
		if _, err := WriteBulkSegment(context.Background(), destination, collection, source, BulkSegmentOptions{}); err != nil {
			b.Fatal(err)
		}
	}
}

func sliceBulkSource(input []BulkInput) BulkSource {
	return func(ctx context.Context, yield func(BulkInput) error) error {
		for _, row := range input {
			if err := yield(row); err != nil {
				return err
			}
		}
		return nil
	}
}
