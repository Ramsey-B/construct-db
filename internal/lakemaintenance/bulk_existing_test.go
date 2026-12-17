package lakemaintenance

import (
	"errors"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
)

func TestExistingPageContract(t *testing.T) {
	q := BulkRegisterRequest{Table: "generation", Operation: "page1", Mode: "existing_page", IdempotencyKey: "018f0000-0000-7000-8000-000000000001", ExpectedUUID: "00000000-0000-0000-0000-000000000001", Files: []BulkRegisterFile{{Source: "s3://test/accepted/file.parquet", Digest: strings.Repeat("a", 64), Rows: 2, Bytes: 100, ETag: "\"object-etag\""}}}
	if err := validateBulkRegister(Config{Namespace: "fixture"}, q); err != nil {
		t.Fatal(err)
	}
	empty := q
	empty.Files = append([]BulkRegisterFile(nil), q.Files...)
	empty.Files[0].Rows = 0
	if err := validateBulkRegister(Config{Namespace: "fixture"}, empty); err != nil {
		t.Fatal("zero-live-row prepared unit must remain registerable", err)
	}
	duplicate := q
	duplicate.Files = append(append([]BulkRegisterFile(nil), q.Files...), q.Files[0])
	duplicate.Files[1].Digest = strings.Repeat("b", 64)
	if validateBulkRegister(Config{Namespace: "fixture"}, duplicate) == nil {
		t.Fatal("same path with another receipt accepted")
	}
	for _, mode := range []string{"generation_manifests", "generation_manifest_references"} {
		retired := q
		retired.Mode = mode
		if err := validateBulkRegister(Config{Namespace: "fixture"}, retired); err == nil {
			t.Fatal("retired generation transport accepted", mode)
		}
	}
	s := &table.Snapshot{SnapshotID: 7, Summary: &table.Summary{Properties: map[string]string{bulkOperationProperty: q.Operation, existingPageProofProperty: existingPageProof(q)}}}
	if replay, err := existingPageReplay(s, q); err != nil || !replay {
		t.Fatal("lost ACK not replayable", replay, err)
	}
	for _, mutate := range []func(*BulkRegisterRequest){
		func(r *BulkRegisterRequest) { r.Files[0].Rows++ },
		func(r *BulkRegisterRequest) { r.Files[0].ETag = "different" },
		func(r *BulkRegisterRequest) { r.Files[0].Digest = strings.Repeat("b", 64) },
		func(r *BulkRegisterRequest) { r.ExpectedSnapshot = 3 },
		func(r *BulkRegisterRequest) { r.Table = "other" },
	} {
		bad := q
		bad.Files = append([]BulkRegisterFile(nil), q.Files...)
		mutate(&bad)
		if _, err := existingPageReplay(s, bad); !errors.Is(err, ErrConflict) {
			t.Fatal("changed page replayed", err)
		}
	}
	for _, source := range []string{"/tmp/local.parquet", "s3://test/../file.parquet", "s3://test/file.parquet?versionId=old", "https://test/file.parquet", "s3://test/%61.parquet"} {
		bad := q
		bad.Files = append([]BulkRegisterFile(nil), q.Files...)
		bad.Files[0].Source = source
		if validateBulkRegister(Config{Namespace: "fixture"}, bad) == nil {
			t.Fatal("invalid source accepted", source)
		}
	}
	q.Files = append(q.Files, q.Files[0])
	if validateBulkRegister(Config{Namespace: "fixture"}, q) == nil {
		t.Fatal("duplicate page file accepted")
	}
}
