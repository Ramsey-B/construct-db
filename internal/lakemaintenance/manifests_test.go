package lakemaintenance

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

type candidateManifest struct {
	iceberg.ManifestFile
	path    string
	size    int64
	spec    int32
	content iceberg.ManifestContent
	bounds  []iceberg.FieldSummary
}

type manifestTestFile struct {
	scopedFile
	content iceberg.ManifestEntryContent
}

func (f manifestTestFile) ContentType() iceberg.ManifestEntryContent { return f.content }

func TestManifestBucketValidation(t *testing.T) {
	for _, v := range []any{nil, int32(-1), int32(16), int64(0), "0", true, int32(0), int32(15)} {
		f := manifestTestFile{scopedFile: scopedFile{partition: map[int]any{1000: v}}}
		_, err := manifestBucket(f, testScopeSpec())
		_, typed := v.(int32)
		want := typed && v.(int32) >= 0 && v.(int32) < 16
		if (err == nil) != want {
			t.Fatalf("value %v (%T): %v", v, v, err)
		}
	}
	for _, f := range []iceberg.DataFile{nil, manifestTestFile{scopedFile: scopedFile{spec: 1}}, manifestTestFile{content: iceberg.EntryContentPosDeletes}} {
		if _, err := manifestBucket(f, testScopeSpec()); err == nil {
			t.Fatal("invalid data file accepted")
		}
	}
	for _, layout := range []bucketManifestLayout{{wide: true}, {perBucket: map[int32]int{0: 2}}} {
		if layout.optimal() {
			t.Fatal("unprunable layout considered optimal")
		}
	}
}

func (m candidateManifest) FilePath() string                         { return m.path }
func (m candidateManifest) Length() int64                            { return m.size }
func (m candidateManifest) PartitionSpecID() int32                   { return m.spec }
func (m candidateManifest) ManifestContent() iceberg.ManifestContent { return m.content }
func (m candidateManifest) Partitions() []iceberg.FieldSummary       { return m.bounds }

func TestBucketManifestSelection(t *testing.T) {
	makeManifest := func(path string, lo, hi int32) candidateManifest {
		lower, upper := make([]byte, 4), make([]byte, 4)
		binary.LittleEndian.PutUint32(lower, uint32(lo))
		binary.LittleEndian.PutUint32(upper, uint32(hi))
		return candidateManifest{path: path, size: 1024, bounds: []iceberg.FieldSummary{{LowerBound: &lower, UpperBound: &upper}}}
	}
	all := []iceberg.ManifestFile{makeManifest("target-a", 0, 0), makeManifest("target-b", 0, 0)}
	for i := int32(1); i <= 40; i++ {
		all = append(all, makeManifest(fmt.Sprint(i), i, i))
	}
	got := selectBucketManifests(all, 0)
	if len(got) != 2 || !got["target-a"] || !got["target-b"] {
		t.Fatal("unrelated optimal buckets selected", got)
	}
	all = append(all, makeManifest("wide", 3, 7), makeManifest("nested-wide", 4, 5))
	got = selectBucketManifests(all, 0)
	if len(got) != 9 || !got["7"] || got["8"] || !got["wide"] {
		t.Fatal("overlap selection", got)
	}
	all = append(all, candidateManifest{path: "unknown", size: 1})
	got = selectBucketManifests(all, 0)
	if len(got) != manifestInputs || !got["unknown"] {
		t.Fatal("unknown bounds or input cap", got)
	}
	if len(selectBucketManifests([]iceberg.ManifestFile{makeManifest("wide", 0, 1)}, 0)) != 1 {
		t.Fatal("single wide manifest skipped")
	}
}

func TestManifestSelection(t *testing.T) {
	var all []iceberg.ManifestFile
	for i := 40; i >= 0; i-- {
		all = append(all, candidateManifest{path: fmt.Sprintf("%03d", i), size: 1024})
	}
	all = append(all, candidateManifest{path: "delete", size: 1, content: iceberg.ManifestContentDeletes}, candidateManifest{path: "other", size: 1, spec: 1}, candidateManifest{path: "large", size: manifestTarget}, candidateManifest{path: "invalid", size: -1})
	got := selectManifests(all, 0)
	if len(got) != 32 || !got["000"] || !got["031"] || got["032"] || got["delete"] || got["other"] || got["large"] || got["invalid"] {
		t.Fatal(got)
	}
	for i := range all[:41] {
		all[i] = candidateManifest{path: fmt.Sprint(i), size: manifestTarget / 4}
	}
	if len(selectManifests(all[:41], 0)) != 4 {
		t.Fatal("input byte bound")
	}
}

func TestManifestCommitMarker(t *testing.T) {
	base := int64(9007199254741007)
	snap := &table.Snapshot{SnapshotID: base + 1, ParentSnapshotID: &base, TimestampMs: 1234, SequenceNumber: 9, ManifestList: "s3://test/list.avro", Summary: &table.Summary{Operation: table.OpReplace, Properties: iceberg.Properties{"total-records": "17"}}}
	u := table.NewAddSnapshotUpdate(snap)
	before, _ := json.Marshal(u)
	marked, err := markManifestCommit([]table.Update{u}, base, "job")
	if err != nil {
		t.Fatal(err)
	}
	after, _ := json.Marshal(u)
	if string(before) != string(after) {
		t.Fatal("mutated upstream update")
	}
	wire, err := json.Marshal(marked[0])
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Snapshot table.Snapshot `json:"snapshot"`
	}
	if err = json.Unmarshal(wire, &got); err != nil {
		t.Fatal(err)
	}
	if got.Snapshot.Summary.Properties[operationProperty] != "job" || got.Snapshot.Summary.Properties[kindProperty] != "manifests" {
		t.Fatal("marker missing")
	}
	delete(got.Snapshot.Summary.Properties, operationProperty)
	if got.Snapshot.Summary.Properties[recordIdentityProperty] != recordIdentityVersion {
		t.Fatal("missing exact manifest identity proof")
	}
	delete(got.Snapshot.Summary.Properties, recordIdentityProperty)
	if got.Snapshot.Summary.Properties[recordContentProperty] != recordContentVersion {
		t.Fatal("missing exact manifest content proof")
	}
	delete(got.Snapshot.Summary.Properties, recordContentProperty)
	delete(got.Snapshot.Summary.Properties, kindProperty)
	if !reflect.DeepEqual(&got.Snapshot, snap) {
		t.Fatal("changed snapshot evidence")
	}
	for _, updates := range [][]table.Update{nil, {u, u}} {
		if _, err = markManifestCommit(updates, base, "job"); err == nil {
			t.Fatal("invalid snapshot count")
		}
	}
	if _, err = markManifestCommit([]table.Update{u}, base-1, "job"); err == nil {
		t.Fatal("wrong parent")
	}
	snap.Summary.Operation = table.OpAppend
	if _, err = markManifestCommit([]table.Update{u}, base, "job"); err == nil {
		t.Fatal("wrong operation")
	}
}

func TestManifestIOBlocksPayload(t *testing.T) {
	fs := boundedIO{ctx: context.Background(), b: &budget{limits: DefaultBudgets()}, metadataOnly: true}
	for _, name := range []string{"data.parquet", "unknown", "metadata.json"} {
		if _, err := fs.Open(name); err == nil {
			t.Fatal("payload open allowed")
		}
		if _, err := fs.Create(name); err == nil {
			t.Fatal("payload create allowed")
		}
	}
	if fs.b.snapshot().Opens != 0 {
		t.Fatal("attempted payload IO")
	}
}
