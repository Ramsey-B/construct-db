package lakemaintenance

import (
	"errors"
	"github.com/apache/iceberg-go/table"
	"strings"
	"testing"
)

func TestOwnedReplacementBindsRemovedFilesAndPredecessor(t *testing.T) {
	q := BulkRegisterRequest{Table: "members", Operation: "replace", Mode: "replace_owned", ExpectedUUID: "00000000-0000-0000-0000-000000000001", ExpectedSnapshot: 7, Removed: []string{"s3://test/old.parquet"}, Files: []BulkRegisterFile{{Source: "s3://test/new.parquet", Digest: strings.Repeat("a", 64), Rows: 0, Bytes: 100, ETag: "etag"}}}
	if err := validateBulkRegister(Config{Namespace: "fixture"}, q); err != nil {
		t.Fatal(err)
	}
	parent := int64(7)
	s := &table.Snapshot{SnapshotID: 8, ParentSnapshotID: &parent, Summary: &table.Summary{Properties: map[string]string{bulkOperationProperty: q.Operation, existingPageProofProperty: existingPageProof(q)}}}
	if replay, err := existingPageReplay(s, q); err != nil || !replay {
		t.Fatal(replay, err)
	}
	for _, mutate := range []func(*BulkRegisterRequest){func(r *BulkRegisterRequest) { r.Removed = []string{"s3://test/other.parquet"} }, func(r *BulkRegisterRequest) { r.Bootstrap = true }, func(r *BulkRegisterRequest) { r.ExpectedSnapshot = 9 }} {
		bad := q
		mutate(&bad)
		if _, err := existingPageReplay(s, bad); !errors.Is(err, ErrConflict) {
			t.Fatal("changed replacement replayed", err)
		}
	}
	bad := q
	bad.Removed = []string{q.Files[0].Source}
	if validateBulkRegister(Config{Namespace: "fixture"}, bad) == nil {
		t.Fatal("same file added and removed")
	}
	bad = q
	bad.Bootstrap = true
	if validateBulkRegister(Config{Namespace: "fixture"}, bad) == nil {
		t.Fatal("bootstrap mixed with explicit removals")
	}
	bad = q
	bad.Files = nil
	if err := validateBulkRegister(Config{Namespace: "fixture"}, bad); err != nil {
		t.Fatal("removal-only transition rejected", err)
	}
}
