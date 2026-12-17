package lakerecords

import (
	"strings"
	"testing"

	"jsonstorage/internal/schemacatalog"
)

func TestNativeFieldValueRecordBindsRevisionAndContent(t *testing.T) {
	raw := []byte(`{"id":"device-1","owners":[{"id":"user-1"}]}`)
	proof := hashString(string(raw))
	got, err := nativeFieldValueRecord(schemacatalog.InferenceRecord{ID: "device-1", Version: "17:" + proof, Raw: raw})
	if err != nil || got.ID != "device-1" || got.Revision != 17 || got.Proof != proof || string(got.Raw) != string(raw) || got.Deleted {
		t.Fatalf("native record: %+v %v", got, err)
	}
	for _, version := range []string{"", "0:" + proof, "x:" + proof, "1:short", "1:" + strings.Repeat("0", 64)} {
		if _, err = nativeFieldValueRecord(schemacatalog.InferenceRecord{ID: "device-1", Version: version, Raw: raw}); err == nil {
			t.Fatalf("accepted invalid native version %q", version)
		}
	}
}

func TestFieldValueJobTraversalShape(t *testing.T) {
	base := fieldValueJob{
		Generation: 1,
		Pin:        strings.Repeat("a", 48),
		Snapshot: TableSnapshot{
			TableUUID: "00000000-0000-0000-0000-000000000001", SnapshotID: 7,
			MetadataLocation: "s3://bucket/table/metadata/v1.metadata.json",
		},
	}
	if !validFieldValueJob(base) {
		t.Fatal("legacy unstarted job rejected")
	}
	base.Traversal, base.Unit, base.Cursor = "native_units_v1", 9, "row:4096"
	if !validFieldValueJob(base) {
		t.Fatal("native traversal rejected")
	}
	for _, mutate := range []func(*fieldValueJob){
		func(j *fieldValueJob) { j.Traversal = "unknown" },
		func(j *fieldValueJob) { j.Traversal, j.Unit = "global_record_id_v1", 1 },
		func(j *fieldValueJob) { j.Unit = -1 },
		func(j *fieldValueJob) { j.TableGeneration = "bad-generation" },
	} {
		probe := base
		mutate(&probe)
		if validFieldValueJob(probe) {
			t.Fatalf("accepted invalid traversal: %+v", probe)
		}
	}
}
