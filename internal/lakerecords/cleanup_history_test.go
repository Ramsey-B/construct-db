package lakerecords

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

func TestMetadataRotation(t *testing.T) {
	const dir = "s3://test/t/metadata/"
	base := dir + "head.gz.metadata.json"
	var m retentionMetadata
	for i := range 10 {
		m.History = append(m.History, metadataHistoryEntry{fmt.Sprintf("%s%05d.gz.metadata.json", dir, i)})
	}
	plan := func(pins map[string]bool, limit int) RetentionSelection {
		s := RetentionSelection{Base: TableSnapshot{MetadataLocation: base}, RetainedFiles: -1, Reachability: manifestGraphProof, ExpireSnapshots: []int64{1}, RetainedSnapshots: []int64{2}, CandidateFiles: []string{dir + "old.avro"}}
		s.planRotation(m, pins, limit)
		return s
	}
	for _, test := range []struct {
		pin         string
		limit, want int
	}{
		{base, 256, 8}, {m.History[4].File, 256, 4}, {m.History[0].File, 256, 0}, {"", 256, 0}, {base, 5, 4}, {base, 2, 0},
	} {
		s := plan(map[string]bool{test.pin: true}, test.limit)
		if len(s.CandidateFiles) != 1+test.want || (s.Rotation != nil) != (test.want > 0) || !validReachability(s) || slices.Contains(s.CandidateFiles, test.pin) {
			t.Fatal(test, s)
		}
		if test.want == 0 {
			continue
		}
		if s.Rotation.Keep != 11-test.want || !slices.IsSorted(s.CandidateFiles) {
			t.Fatal("rotation exceeds budget or loses pinned suffix")
		}
		s.Digest = retentionDigest(s, nil)
		job := CleanupJob{Selection: s}
		b := CleanupObjectBinding{Selection: s.Digest, Store: strings.Repeat("f", 64)}
		for _, file := range s.CandidateFiles {
			b.Objects = append(b.Objects, CleanupObjectVersion{file, "v1"})
		}
		job.Objects = &b
		wire, _ := json.Marshal(job)
		var replay CleanupJob
		if json.Unmarshal(wire, &replay) != nil || replay.Selection.Digest != retentionDigest(replay.Selection, nil) || !validCleanupBinding(replay, *replay.Objects) {
			t.Fatal("lost frozen proof")
		}
		replay.Selection.CandidateFiles[0] = base
		replay.Objects.Objects[0].Path = base
		if validCleanupBinding(replay, *replay.Objects) {
			t.Fatal("replacement accepted")
		}
	}
	m.Properties = map[string]string{"write.metadata.previous-versions-max": "30"}
	if plan(nil, 256).Rotation != nil {
		t.Fatal("overrode user policy")
	}
	m.Properties = nil
	for _, p := range []string{base, m.History[2].File, "s3://test/other/metadata/old.metadata.json", dir + "nested/x.metadata.json", dir + "x.json"} {
		m.History[0].File = p
		if plan(nil, 256).Rotation != nil {
			t.Fatal("bad history", p)
		}
	}
}
