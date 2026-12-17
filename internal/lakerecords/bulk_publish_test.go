package lakerecords

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"jsonstorage/internal/jsonprofile"

	_ "github.com/duckdb/duckdb-go/v2"
)

func TestCompareBulkSourceUsesCompleteOrderIndependentRowDigest(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, err = db.Exec(`CREATE TABLE source(
 tenant_id VARCHAR,collection_id VARCHAR,record_id VARCHAR,revision BIGINT,
 operation_id VARCHAR,deleted BOOLEAN,raw_bytes BLOB,content_hash VARCHAR,
 profile_json BLOB,projection_complete BOOLEAN);
INSERT INTO source VALUES
 ('tenant','devices','b',2,'op-b',false,encode('{"v":2}'),sha256(encode('{"v":2}')),encode('{"p":2}'),false),
 ('tenant','devices','a',1,'op-a',false,encode('{"v":1}'),sha256(encode('{"v":1}')),encode('{"p":1}'),true);
CREATE TABLE target AS SELECT * FROM source ORDER BY record_id DESC;`)
	if err != nil {
		t.Fatal(err)
	}
	equal, err := compareBulkSource(context.Background(), db, "target", "source", 2)
	if err != nil || !equal {
		t.Fatalf("reordered equal image rejected: %v %v", equal, err)
	}
	if _, err = db.Exec(`UPDATE target SET raw_bytes=encode('{"v":9}') WHERE record_id='a'`); err != nil {
		t.Fatal(err)
	}
	equal, err = compareBulkSource(context.Background(), db, "target", "source", 2)
	if err != nil || equal {
		t.Fatalf("raw difference accepted: %v %v", equal, err)
	}
	if _, err = db.Exec(`UPDATE target SET raw_bytes=encode('{"v":1}'),deleted=true WHERE record_id='a'`); err != nil {
		t.Fatal(err)
	}
	equal, err = compareBulkSource(context.Background(), db, "target", "source", 2)
	if err != nil || equal {
		t.Fatalf("scalar difference accepted: %v %v", equal, err)
	}
	if _, err = db.Exec(`DELETE FROM target WHERE record_id='a'`); err != nil {
		t.Fatal(err)
	}
	equal, err = compareBulkSource(context.Background(), db, "target", "source", 2)
	if err != nil || equal {
		t.Fatalf("row-count difference accepted: %v %v", equal, err)
	}
}

func TestBulkSnapshotDeltaRequiresAppendOnlyExactFiles(t *testing.T) {
	a := bulkSnapshotFile{Path: "s3://bucket/a.parquet", Rows: 2}
	b := bulkSnapshotFile{Path: "s3://bucket/b.parquet", Rows: 3}
	added, err := bulkSnapshotDelta([]bulkSnapshotFile{a}, []bulkSnapshotFile{a, b})
	if err != nil || len(added) != 1 || added[0] != b {
		t.Fatalf("append delta: %+v %v", added, err)
	}
	if _, err = bulkSnapshotDelta([]bulkSnapshotFile{a}, []bulkSnapshotFile{{Path: a.Path, Rows: 9}, b}); !errors.Is(err, ErrEvidence) {
		t.Fatalf("changed retained file accepted: %v", err)
	}
	if _, err = bulkSnapshotDelta([]bulkSnapshotFile{a}, []bulkSnapshotFile{b}); !errors.Is(err, ErrConflict) {
		t.Fatalf("removed file accepted: %v", err)
	}
}

func TestBulkCommitGroupHasFixedFileAndByteBounds(t *testing.T) {
	segments := make([]BulkSegment, 10)
	for i := range segments {
		segments[i] = BulkSegment{Path: string(rune('a' + i)), Rows: 2, FileBytes: 20 << 20}
	}
	group := bulkCommitGroup(segments)
	if len(group) != 1 || bulkSegmentsRows(group) != 2 {
		t.Fatalf("byte-bounded group: %d segments, %d rows", len(group), bulkSegmentsRows(group))
	}
	for i := range segments {
		segments[i].FileBytes = 1 << 20
	}
	if group = bulkCommitGroup(segments); len(group) != maxBulkCommitSegments {
		t.Fatalf("file-bounded group: %d segments", len(group))
	}
	segments[0].FileBytes = maxBulkCommitFileBytes + 1
	if group = bulkCommitGroup(segments); len(group) != 1 {
		t.Fatalf("oversized segment must make progress alone: %d", len(group))
	}
}

func TestDirectBulkRegistrarUsesOneDeterministicCommitGroup(t *testing.T) {
	segments := []BulkSegment{
		{Path: "b.parquet", SHA256: "bb", Rows: 2, FileBytes: 20 << 20},
		{Path: "a.parquet", SHA256: "aa", Rows: 3, FileBytes: 20 << 20},
		{Path: "c.parquet", SHA256: "cc", Rows: 4, FileBytes: 20 << 20},
	}
	store := &Store{bulkRegister: func(context.Context, string, TableSnapshot, string, []BulkRegistrationFile) error { return nil }}
	if group := store.bulkCommitGroup(segments); len(group) != len(segments) {
		t.Fatalf("direct registration split %d immutable files", len(group))
	}
	a := bulkRegistrationOperation(segments)
	b := bulkRegistrationOperation(append([]BulkSegment(nil), segments...))
	if a != b || len(a) != 69 {
		t.Fatalf("unstable registration identity %q %q", a, b)
	}
	reordered := []BulkSegment{segments[1], segments[0], segments[2]}
	if bulkRegistrationOperation(reordered) == a {
		t.Fatal("registration identity ignored manifest order")
	}
}

func TestCompareBulkRegisteredFilesIsExactAndSegmentBounded(t *testing.T) {
	dir := t.TempDir()
	segment, err := WriteBulkSegment(context.Background(), filepath.Join(dir, "stage.parquet"), jsonprofile.Collection{TenantID: "tenant", CollectionID: "devices"}, sliceBulkSource([]BulkInput{
		{RecordID: "a", Revision: 1, OperationID: "op-a", Raw: []byte(`{"v":1}`)},
		{RecordID: "b", Revision: 1, OperationID: "op-b", Raw: []byte(`{"v":2}`)},
	}), BulkSegmentOptions{})
	if err != nil {
		t.Fatal(err)
	}
	name := segment.SHA256 + ".parquet"
	if err = os.Rename(segment.Path, filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
	segment.Path = name
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	added := []bulkSnapshotFile{{Path: filepath.Join(dir, name), Rows: segment.Rows}}
	equal, err := compareBulkRegisteredFiles(context.Background(), db, dir, []BulkSegment{segment}, added)
	if err != nil || !equal {
		t.Fatalf("registered file equality: %v %v", equal, err)
	}
	added[0].Rows++
	if equal, err = compareBulkRegisteredFiles(context.Background(), db, dir, []BulkSegment{segment}, added); err != nil || equal {
		t.Fatalf("wrong manifest row count accepted: %v %v", equal, err)
	}
}
