package lakemaintenance

import (
	"slices"
	"strings"
	"testing"
)

func TestMetadataRotationProof(t *testing.T) {
	const dir = "s3://test/t/metadata/"
	const base = dir + "base.gz.metadata.json"
	files := []string{dir + "c.metadata.json", dir + "a.metadata.json", dir + "b.metadata.json", dir + "d.metadata.json"}
	retired := []string{files[1], files[0]}
	retained := []string{files[2], files[3], base}
	r := metadataRotation{3, historyDigest(retired), historyDigest(retained)}
	if !r.matchesBase(files, base) || !r.matchesSuffix(retained, base, false) || !r.matchesSuffix(append(retained, dir+"trim.metadata.json"), base, true) {
		t.Fatal("valid catalog state refused")
	}
	changed := slices.Clone(files)
	changed[0] = dir + "replacement.metadata.json"
	if r.matchesBase(changed, base) || r.matchesSuffix(files, base, false) || r.matchesSuffix(retained, base, true) || r.matchesSuffix(append(retained, base), base, true) {
		t.Fatal("unexpected catalog state accepted")
	}
	req := ObjectRequest{MetadataLocation: base, Selection: strings.Repeat("b", 64), ManifestGraph: true, Paths: retired}
	if validObjectRequest(req) {
		t.Fatal("manifest-only proof deletes JSON")
	}
	req.Rotation = &r
	if !validObjectRequest(req) {
		t.Fatal("bound metadata refused")
	}
	for _, file := range []string{base, dir + "z.metadata.json", "s3://test/z/metadata/z.metadata.json", dir + "sub/z.metadata.json"} {
		req.Paths = []string{retired[0], file}
		if validObjectRequest(req) {
			t.Fatal("substituted deletion", file)
		}
		r.Removed = historyDigest(req.Paths)
		if file != dir+"z.metadata.json" && validObjectRequest(req) {
			t.Fatal("invalid object scope", file)
		}
	}
}
