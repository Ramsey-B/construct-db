package lakemaintenance

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	icebergcatalog "github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func bulkTestSnapshot(id int64, parent *int64, operation string) table.Snapshot {
	snapshot := table.Snapshot{SnapshotID: id, ParentSnapshotID: parent}
	if operation != "" {
		snapshot.Summary = &table.Summary{Properties: iceberg.Properties{bulkOperationProperty: operation}}
	}
	return snapshot
}

func TestBulkReplayAcceptsCommittedAncestorOnly(t *testing.T) {
	one, two, three := int64(1), int64(2), int64(3)
	snapshots := []table.Snapshot{
		bulkTestSnapshot(one, nil, ""),
		bulkTestSnapshot(two, &one, "bulk-a"),
		bulkTestSnapshot(three, &two, "bulk-b"),
		bulkTestSnapshot(4, &one, "side-branch"),
	}

	if id, replay := bulkReplaySnapshots(&snapshots[2], snapshots, "bulk-a"); id != two || !replay {
		t.Fatalf("ancestor replay id=%d replay=%t", id, replay)
	}
	if id, replay := bulkReplaySnapshots(&snapshots[2], snapshots, "bulk-b"); id != three || !replay {
		t.Fatalf("current replay id=%d replay=%t", id, replay)
	}
	if id, replay := bulkReplaySnapshots(&snapshots[2], snapshots, "side-branch"); id != 4 || replay {
		t.Fatalf("side-branch replay id=%d replay=%t", id, replay)
	}
	if id, replay := bulkReplaySnapshots(&snapshots[2], snapshots, "missing"); id != 0 || replay {
		t.Fatalf("missing replay id=%d replay=%t", id, replay)
	}
}

func TestBulkReplayRejectsAmbiguousOrBrokenHistory(t *testing.T) {
	one, missing := int64(1), int64(99)
	ambiguous := []table.Snapshot{
		bulkTestSnapshot(one, nil, "same"),
		bulkTestSnapshot(2, &one, "same"),
	}
	if id, replay := bulkReplaySnapshots(&ambiguous[1], ambiguous, "same"); id != 0 || replay {
		t.Fatalf("ambiguous replay id=%d replay=%t", id, replay)
	}

	broken := []table.Snapshot{
		bulkTestSnapshot(one, nil, "bulk-a"),
		bulkTestSnapshot(3, &missing, ""),
	}
	if id, replay := bulkReplaySnapshots(&broken[1], broken, "bulk-a"); id != one || replay {
		t.Fatalf("broken replay id=%d replay=%t", id, replay)
	}
	if id, replay := bulkReplaySnapshots(nil, broken, "bulk-a"); id != 0 || replay {
		t.Fatalf("nil-current replay id=%d replay=%t", id, replay)
	}
}

func TestBulkReplaceReplayRequiresCurrentOperation(t *testing.T) {
	one, two := int64(1), int64(2)
	snapshots := []table.Snapshot{
		bulkTestSnapshot(one, nil, "replace-a"),
		bulkTestSnapshot(two, &one, "replace-b"),
	}
	// Replacement replay is intentionally stricter than append replay: once a
	// newer replacement is current, an old worker may not republish its descriptor.
	if id, replay := bulkReplaySnapshots(&snapshots[1], snapshots, "replace-a"); id != one || !replay {
		t.Fatal("append ancestry fixture is invalid")
	}
	if snapshots[1].Summary.Properties[bulkOperationProperty] == "replace-a" {
		t.Fatal("replacement fixture did not advance")
	}
	if id, replay := bulkReplaceReplaySnapshot(&snapshots[1], "replace-a"); id != 0 || replay {
		t.Fatalf("stale replacement replayed: id=%d replay=%t", id, replay)
	}
	if id, replay := bulkReplaceReplaySnapshot(&snapshots[1], "replace-b"); id != two || !replay {
		t.Fatalf("current replacement did not replay: id=%d replay=%t", id, replay)
	}
}

func TestBulkRegisterModeDefaultsAndValidates(t *testing.T) {
	if got := bulkRegisterMode(BulkRegisterRequest{}); got != "append" {
		t.Fatal(got)
	}
	if got := bulkRegisterMode(BulkRegisterRequest{Mode: "replace_all"}); got != "replace_all" {
		t.Fatal(got)
	}
	partition := int32(0)
	request := BulkRegisterRequest{Table: "memberships", Operation: "replace", Mode: "replace_all",
		ExpectedUUID: "00000000-0000-0000-0000-000000000001", Files: []BulkRegisterFile{{
			Source: "/tmp/membership.parquet", Digest: string(make([]byte, 64)), Rows: 1, Bytes: 1, Partition: &partition,
		}}}
	request.Files[0].Digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if validateBulkRegister(Config{Namespace: "default"}, request) == nil {
		t.Fatal("partitioned replace-all request was accepted")
	}
	request.Files[0].Partition = nil
	request.Files[0].Rows = 0
	if err := validateBulkRegister(Config{Namespace: "default"}, request); err != nil {
		t.Fatal("typed empty replacement rejected", err)
	}
	request.Mode = "append"
	if validateBulkRegister(Config{Namespace: "default"}, request) == nil {
		t.Fatal("empty append accepted")
	}
	request.Mode = "replace_all"
	request.Files[0].Rows = -1
	if validateBulkRegister(Config{Namespace: "default"}, request) == nil {
		t.Fatal("negative replacement accepted")
	}
}

func writeBulkReplaceFixture(t *testing.T, path string, values []string) BulkRegisterFile {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "tenant", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "namespace", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "collection", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "field_id", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value_type", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value_digest", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "digest_key_id", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	for index, value := range values {
		for column, item := range []string{"tenant", "default", "devices", fmt.Sprintf("field-%d", index), "string", value, "key-1"} {
			builder.Field(column).(*array.StringBuilder).Append(item)
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	output, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := pqarrow.NewFileWriter(schema, output, nil, pqarrow.DefaultWriterProps())
	if err == nil {
		err = writer.Write(record)
	}
	if writer != nil {
		err = errors.Join(err, writer.Close())
	} else {
		err = errors.Join(err, output.Close())
	}
	if err != nil {
		t.Fatal(err)
	}
	wire, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(wire)
	return BulkRegisterFile{Source: path, Digest: hex.EncodeToString(digest[:]), Rows: int64(len(values)), Bytes: int64(len(wire))}
}

func TestBulkReplaceAllMinIOIceberg(t *testing.T) {
	if os.Getenv("LAKE_BULK_REPLACE_INTEGRATION") != "1" {
		t.Skip("explicit MinIO/Lakekeeper replacement qualification")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	config := Config{Catalog: "http://catalog:8181/catalog", Warehouse: "collections_local",
		Namespace: fmt.Sprintf("membership_replace_%d", time.Now().UnixNano()), S3Endpoint: "http://minio:9000",
		S3Region: "us-east-1", S3Key: "lake-local", S3Secret: "lake-local-test-password"}
	storage, err := storageProperties(config)
	if err != nil {
		t.Fatal(err)
	}
	cat, err := rest.NewCatalog(ctx, "membership-replace", config.Catalog,
		rest.WithWarehouseLocation(config.Warehouse), rest.WithHeaders(map[string]string{"X-Iceberg-Access-Delegation": ""}),
		rest.WithAdditionalProps(storage))
	if err != nil {
		t.Fatal(err)
	}
	if err = cat.CreateNamespace(ctx, table.Identifier{config.Namespace}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "tenant", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 2, Name: "namespace", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 3, Name: "collection", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 4, Name: "field_id", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 5, Name: "value_type", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 6, Name: "value_digest", Type: iceberg.PrimitiveTypes.String, Required: false},
		iceberg.NestedField{ID: 7, Name: "digest_key_id", Type: iceberg.PrimitiveTypes.String, Required: false})
	created, err := cat.CreateTable(ctx, table.Identifier{config.Namespace, "memberships"}, schema,
		icebergcatalog.WithProperties(iceberg.Properties{"format-version": "2", "write.metadata.delete-after-commit.enabled": "false"}))
	if err != nil {
		t.Fatal(err)
	}
	first := writeBulkReplaceFixture(t, t.TempDir()+"/first.parquet", []string{fmt.Sprintf("%064x", 1), fmt.Sprintf("%064x", 2)})
	result, err := RegisterBulkFiles(ctx, config, BulkRegisterRequest{Table: "memberships", Operation: "replace-first",
		Mode: "replace_all", ExpectedUUID: created.Metadata().TableUUID().String(), Files: []BulkRegisterFile{first}})
	if err != nil || result.Before != 0 || result.After == 0 || result.Rows != 2 {
		t.Fatalf("initial replacement result=%+v err=%v", result, err)
	}
	second := writeBulkReplaceFixture(t, t.TempDir()+"/second.parquet", []string{fmt.Sprintf("%064x", 3)})
	result, err = RegisterBulkFiles(ctx, config, BulkRegisterRequest{Table: "memberships", Operation: "replace-second",
		Mode: "replace_all", ExpectedUUID: created.Metadata().TableUUID().String(), ExpectedSnapshot: result.After,
		Files: []BulkRegisterFile{second}})
	if err != nil || result.After == 0 || result.After == result.Before || result.Rows != 1 {
		t.Fatalf("replacement result=%+v err=%v", result, err)
	}
	loaded, err := cat.LoadTable(ctx, table.Identifier{config.Namespace, "memberships"})
	if err != nil {
		t.Fatal(err)
	}
	qualified := table.New(loaded.Identifier(), loaded.Metadata(), loaded.MetadataLocation(), func(ctx context.Context) (icebergio.IO, error) {
		return icebergio.LoadFS(ctx, storage, loaded.MetadataLocation())
	}, cat)
	tasks, err := qualified.Scan().PlanFiles(ctx)
	if err != nil || len(tasks) != 1 || tasks[0].File.Count() != 1 || tasks[0].File.FilePath() != result.Paths[0] {
		t.Fatalf("replacement retained stale membership files: tasks=%d result=%+v err=%v", len(tasks), result, err)
	}
	replay, err := RegisterBulkFiles(ctx, config, BulkRegisterRequest{Table: "memberships", Operation: "replace-second",
		Mode: "replace_all", ExpectedUUID: created.Metadata().TableUUID().String(), ExpectedSnapshot: result.Before,
		Files: []BulkRegisterFile{second}})
	if err != nil || !replay.Replay || replay.After != result.After {
		t.Fatalf("replacement replay result=%+v err=%v", replay, err)
	}
	if _, err = RegisterBulkFiles(ctx, config, BulkRegisterRequest{Table: "memberships", Operation: "replace-first",
		Mode: "replace_all", ExpectedUUID: created.Metadata().TableUUID().String(), Files: []BulkRegisterFile{first}}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale replacement operation was accepted: %v", err)
	}
}
