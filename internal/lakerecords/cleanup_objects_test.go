package lakerecords

import (
	"encoding/json"
	"strings"
	"testing"

	"jsonstorage/internal/jsonprofile"
)

func TestCleanupObjectBinding(t *testing.T) {
	j := CleanupJob{Selection: RetentionSelection{Base: TableSnapshot{MetadataLocation: "s3://b/t/metadata/a.json"}, Digest: strings.Repeat("a", 64), CandidateFiles: []string{"s3://b/t/data/old.parquet"}, RetainedPaths: []string{"s3://b/t/data/live.parquet"}}}
	b := CleanupObjectBinding{Store: strings.Repeat("b", 64), Selection: j.Selection.Digest, Objects: []CleanupObjectVersion{{j.Selection.CandidateFiles[0], "v1"}}}
	if !validCleanupBinding(j, b) {
		t.Fatal("valid binding rejected")
	}
	for _, v := range []string{"", "null", strings.Repeat("v", 1025)} {
		b.Objects[0].VersionID = v
		if validCleanupBinding(j, b) {
			t.Fatal("invalid version accepted")
		}
	}
	b.Objects[0].VersionID = "v1"
	j.Selection.RetainedPaths = append(j.Selection.RetainedPaths, b.Objects[0].Path)
	if validCleanupBinding(j, b) {
		t.Fatal("retained path accepted")
	}
}

func TestManifestObjectBinding(t *testing.T) {
	s := RetentionSelection{Base: TableSnapshot{MetadataLocation: "s3://bucket/t/metadata/head.metadata.json"}, RetainedFiles: -1, RetainedSnapshots: []int64{2}, ExpireSnapshots: []int64{1}, CandidateFiles: []string{"s3://bucket/t/metadata/list.avro"}}
	check := func() bool {
		s.Digest = retentionDigest(s, nil)
		return validCleanupBinding(CleanupJob{Selection: s}, CleanupObjectBinding{Store: strings.Repeat("a", 64), Selection: s.Digest, Objects: []CleanupObjectVersion{{s.CandidateFiles[0], "v1"}}})
	}
	s.Reachability = "manifest-pages-v1"
	if check() {
		t.Fatal("payload-only job gained metadata authority")
	}
	s.Reachability = manifestGraphProof
	if !check() {
		t.Fatal("graph proof rejected")
	}
	for _, path := range []string{s.Base.MetadataLocation, "s3://bucket/other/metadata/list.avro", "s3://bucket/t/metadata/nested/list.avro", "s3://bucket/t/metadata/*.avro"} {
		s.CandidateFiles[0] = path
		if check() {
			t.Fatal("unsafe graph binding", path)
		}
	}
}

func TestCleanupObjectProgressEvidence(t *testing.T) {
	j := CleanupJob{Collection: jsonprofile.Collection{TenantID: "t", CollectionID: "c"}, Selection: RetentionSelection{Generation: 1, Base: TableSnapshot{TableUUID: "00000000-0000-0000-0000-000000000001", MetadataLocation: "s3://b/t/metadata/a.metadata.json", SnapshotID: 1}, CandidateFiles: []string{"s3://b/t/data/a.parquet", "s3://b/t/data/b.parquet"}}}
	j.Selection.Digest = retentionDigest(j.Selection, j.Protected)
	j.Objects = &CleanupObjectBinding{Store: strings.Repeat("b", 64), Selection: j.Selection.Digest, Objects: []CleanupObjectVersion{{j.Selection.CandidateFiles[0], "v1"}, {j.Selection.CandidateFiles[1], "v2"}}}
	wire, _ := json.Marshal(j)
	for _, test := range []struct {
		state     string
		completed int
		valid     bool
	}{{"deleting", 0, true}, {"deleting", 1, true}, {"settled", 2, true}, {"settled", 1, false}, {"prepared", 1, false}, {"deleting", 3, false}, {"deleting", -1, false}} {
		got, err := decodeCleanup(cleanupValues{1, test.state, wire, test.completed})
		if (err == nil) != test.valid || err == nil && got.CompletedObjects != test.completed {
			t.Fatal(test, got.CompletedObjects, err)
		}
	}
}
