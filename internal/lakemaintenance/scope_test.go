package lakemaintenance

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func testScopeSpec() iceberg.PartitionSpec {
	return iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "key_bucket", Transform: iceberg.BucketTransform{NumBuckets: 16}})
}

func TestBindCurrentScope(t *testing.T) {
	spec := testScopeSpec()
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://fixture/t", iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	wrap := func(m table.Metadata) *table.Table {
		return table.New(table.Identifier{"t"}, m, "s3://fixture/metadata.json", nil, nil)
	}
	if _, err = bindCurrentScope(wrap(meta), "new", BucketScope{}); err == nil {
		t.Fatal("empty current accepted")
	}
	base := int64(9007199254740993)
	appendSnapshot := func(id int64, props iceberg.Properties) {
		snap := &table.Snapshot{SnapshotID: id, SequenceNumber: id - base + 1, TimestampMs: time.Now().UnixMilli(), ManifestList: "s3://fixture/list.avro", Summary: &table.Summary{Operation: table.OpReplace, Properties: props}}
		meta, err = table.UpdateTableMetadata(meta, []table.Update{table.NewAddSnapshotUpdate(snap), table.NewSetSnapshotRefUpdate("main", id, table.BranchRef, 0, 0, 0)}, "")
		if err != nil {
			t.Fatal(err)
		}
	}
	appendSnapshot(base, nil)
	want := BucketScope{}
	got, err := bindCurrentScope(wrap(meta), "new", want)
	if err != nil || got.Snapshot != base || want.Snapshot != 0 {
		t.Fatal(got, err)
	}
	for _, key := range []string{got.key(), got.key() + "junk", "snapshot=-1;spec=0;bucket=0"} {
		original := meta
		appendSnapshot(base+1, iceberg.Properties{operationProperty: "job", scopeProperty: key})
		resolved, e := bindCurrentScope(wrap(meta), "job", want)
		if (e == nil) != (key == got.key()) || e == nil && resolved != got {
			t.Fatalf("scope %q: %+v %v", key, resolved, e)
		}
		if _, e = bindCurrentScope(wrap(meta), "job", BucketScope{Bucket: 1}); e == nil {
			t.Fatal("cross-bucket replay")
		}
		meta = original
	}
	appendSnapshot(base+1, iceberg.Properties{operationProperty: "job", scopeProperty: got.key(), kindProperty: "bucket-manifests"})
	if _, err = bindCurrentScope(wrap(meta), "job", want); err == nil {
		t.Fatal("cross-kind replay")
	}
}

func TestBucketScope(t *testing.T) {
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "record_id", Type: iceberg.PrimitiveTypes.String})
	spec := testScopeSpec()
	s := BucketScope{Snapshot: 9007199254740993, SpecID: spec.ID(), Bucket: 0}
	e, err := s.filter(spec, schema)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = iceberg.BindExpr(schema, e, true); err != nil {
		t.Fatal(err)
	}
	if s.key() != "snapshot=9007199254740993;spec=0;bucket=0" {
		t.Fatal("scope lost snapshot precision")
	}
	for _, invalid := range []BucketScope{{}, {Snapshot: 1, SpecID: 1}, {Snapshot: 1, Bucket: -1}, {Snapshot: 1, Bucket: 16}} {
		if _, err := invalid.filter(spec, schema); err == nil {
			t.Fatal("invalid scope accepted", invalid)
		}
	}
	if _, err := s.filter(iceberg.NewPartitionSpec(), schema); err == nil {
		t.Fatal("unpartitioned table accepted")
	}
}

type scopedFile struct {
	iceberg.DataFile
	spec      int32
	partition map[int]any
}

func (f scopedFile) SpecID() int32          { return f.spec }
func (f scopedFile) Partition() map[int]any { return f.partition }

func TestBucketTaskGuard(t *testing.T) {
	spec := testScopeSpec()
	s := BucketScope{Snapshot: 1, Bucket: 0}
	for _, tc := range []struct {
		file iceberg.DataFile
		ok   bool
	}{
		{scopedFile{partition: map[int]any{1000: int32(0)}}, true},
		{scopedFile{partition: map[int]any{1000: int32(1)}}, false},
		{scopedFile{partition: map[int]any{1000: int64(0)}}, false},
		{scopedFile{spec: 1, partition: map[int]any{1000: int32(0)}}, false},
		{scopedFile{}, false}, {nil, false},
	} {
		if (s.checkFile(tc.file, spec) == nil) != tc.ok {
			t.Fatal(tc)
		}
	}
}

func TestScopedPayloadGuard(t *testing.T) {
	b := &budget{limits: DefaultBudgets(), payloads: map[string]bool{}}
	fs := boundedIO{IO: icebergio.LocalFS{}, ctx: context.Background(), b: b}
	if _, err := fs.Open("unrelated.parquet"); err == nil || b.snapshot().Opens != 0 {
		t.Fatal("unselected payload reached underlying I/O", err)
	}
}

// Explicit fixture generation only; the checked-in IDs are independently verified
// by actual bucket file membership and full-row oracles in the DuckDB integration.
func TestGenerateScopedFixture(t *testing.T) {
	if os.Getenv("LAKE_GENERATE_SCOPED_IDS") != "1" {
		t.Skip("fixture generation only")
	}
	ids := make([][]string, 11)
	tr := iceberg.BucketTransform{NumBuckets: 16}
	for i := 0; ; i++ {
		id := fmt.Sprintf("scoped-%06d", i)
		v := tr.Apply(iceberg.Optional[iceberg.Literal]{Valid: true, Val: iceberg.StringLiteral(id)}).Val.(iceberg.Int32Literal).Value()
		if v <= 10 {
			limit := 16
			if v == 0 {
				limit = 64
			}
			if len(ids[v]) < limit {
				ids[v] = append(ids[v], id)
			}
		}
		count := 0
		for _, bucket := range ids {
			count += len(bucket)
		}
		if count == 224 {
			break
		}
	}
	b, err := json.Marshal(ids)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("scoped_fixture %s", b)
}
