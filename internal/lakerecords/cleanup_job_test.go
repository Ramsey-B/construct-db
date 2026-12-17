package lakerecords

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestCleanupFrozenDigest(t *testing.T) {
	selection := RetentionSelection{Generation: 1, ExpireSnapshots: []int64{1}, RetainedSnapshots: []int64{2}, CandidateFiles: []string{"s3://b/t/data/old.parquet"}, RetainedPaths: []string{"s3://b/t/data/live.parquet"}, RetainedFiles: 1}
	before := retentionDigest(selection, nil)
	selection.RetainedPaths[0] = "s3://b/t/data/other.parquet"
	if retentionDigest(selection, nil) == before {
		t.Fatal("retained closure not bound")
	}
	selection.Digest = "caller controlled"
	if retentionDigest(selection, nil) == selection.Digest {
		t.Fatal("digest not recomputed")
	}
}

func TestCleanupExpiryIDs(t *testing.T) {
	input := []int64{3, 1, 2}
	got, err := sortedExpiry(input)
	if err != nil || !reflect.DeepEqual(got, []int64{1, 2, 3}) || input[0] != 3 {
		t.Fatal(got, input, err)
	}
	for _, bad := range [][]int64{nil, {0}, {-1}, {1, 1}, make([]int64, 17)} {
		if _, err = sortedExpiry(bad); err == nil {
			t.Fatal("invalid selection", bad)
		}
	}
}

func TestCleanupBindingAdmitsBoundedFieldValueSnapshot(t *testing.T) {
	makeJob := func(count int) (CleanupJob, CleanupObjectBinding) {
		selection := RetentionSelection{
			Base: TableSnapshot{TableUUID: "table", SnapshotID: 2,
				MetadataLocation: "s3://bucket/table/metadata/current.metadata.json"},
			Generation: 1, ExpireSnapshots: []int64{1}, RetainedSnapshots: []int64{2}, RetainedFiles: 0,
		}
		objects := make([]CleanupObjectVersion, count)
		for i := range objects {
			path := fmt.Sprintf("s3://bucket/table/data/%04d.parquet", i)
			selection.CandidateFiles = append(selection.CandidateFiles, path)
			objects[i] = CleanupObjectVersion{Path: path, VersionID: "version"}
		}
		selection.Digest = retentionDigest(selection, nil)
		return CleanupJob{Selection: selection}, CleanupObjectBinding{
			Store: strings.Repeat("0", 64), Selection: selection.Digest, Objects: objects,
		}
	}
	job, binding := makeJob(257)
	if !validCleanupBinding(job, binding) {
		t.Fatal("field-value-sized binding was rejected")
	}
	job, binding = makeJob(maxCleanupObjectBinding + 1)
	if validCleanupBinding(job, binding) {
		t.Fatal("oversized cleanup binding was accepted")
	}
}
